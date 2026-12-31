(ns stratum.yggdrasil.checkpoints
  "Private worlds over dedicated Stratum index or dataset generations.
   See doc/private-worlds.md for the exclusive owner and callback contract."
  (:require [konserve.core :as k]
            [stratum.cached-storage :as cache]
            [stratum.yggdrasil.backend :as backend]
            [stratum.yggdrasil.generation :as gen]
            [yggdrasil.history :as history]
            [yggdrasil.protocols :as p])
  (:import [java.io Closeable]
           [java.util.concurrent.locks ReentrantReadWriteLock]))

(def ^:private registry [:datasets :branches])
(def ^:private index-registry [:yggdrasil :branches])
(def ^:private directory [::private :directory])
(def ^:private opts {:sync? true :with-revision? true})

(defn- reject! [why] (throw (ex-info (name why) {:type why})))

(defn- invalidate! [verified]
  (reset! verified {::invalid (Object.)}))

(defn- access [{:keys [^ReentrantReadWriteLock lifecycle backend verified]} mode f]
  (let [lock (if (= mode :shared) (.readLock lifecycle) (.writeLock lifecycle))]
    (when-not (.tryLock lock) (reject! ::busy))
    (try
      (when-not (= mode :close) (backend/check! backend))
      (f)
      (catch Throwable t
        (invalidate! verified)
        (throw t))
      (finally (.unlock lock)))))

(defn- authority [{:keys [store scope seed]}]
  (let [[dir rev] (k/get store directory nil opts)
        roots (:roots dir)]
    (when-not (and rev (= scope (:scope dir)) (= #{:scope :roots} (set (keys dir)))
                   (uuid? seed) (= seed (:canonical roots)
                                   (k/get store registry nil {:sync? true})
                                   (k/get store index-registry nil {:sync? true}))
                   (map? roots) (every? p/check-root! (keys (dissoc roots :canonical)))
                   (every? uuid? (vals roots)))
      (reject! ::invalid-authority))
    [roots rev]))

(defn- install! [{:keys [scope store]} rev roots]
  (second (k/assoc store directory {:scope scope :roots roots}
                   (assoc opts :expected-revision rev))))

(defn- rebuild [owner roots]
  (history/move (assoc history/empty-index ::gen/nodes {} ::gen/columns #{})
                {} roots (partial gen/discover owner)))

;; Call only under the directory monitor or exclusive lifecycle lock.
;; A lost CAS reply or a concurrent invalidation cannot authorize reuse.
(defn- checked [{:keys [verified] :as owner} slot]
  (let [[roots rev] (authority owner)]
    (when (and slot (contains? roots slot))
      (throw (ex-info "Private root already exists" {:type ::p/root-exists :root slot})))
    (let [prior @verified
          reuse? (and (= rev (:revision prior)) (= :incremental (when (::p/scope owner) (:verification (p/checkpoint-config owner)))))
          index (if reuse? prior (assoc (rebuild owner roots) :revision rev))]
      [roots index prior])))

(defn- change! [{:keys [active verified] :as owner} slot transition]
  (locking active
    (let [[roots index prior] (checked owner slot)
          next-roots (transition roots (:parents index))]
      (when-not (= roots next-roots)
        (let [draft (history/move index roots next-roots (partial gen/discover owner))]
          ;; Only installation moves an existing slot to a new ID.
          ;; Refuse a stale native parent even if independently live.
          (doseq [[name child] next-roots
                  :let [base (get roots name)]
                  :when (and base (not= child base))]
            (when-not (= base (get-in draft [:parents child]))
              (reject! ::wrong-parent)))
          (try
            (let [rev (install! owner (:revision index) next-roots)]
              (compare-and-set! verified prior (assoc draft :revision rev)))
            (catch Throwable t
              (invalidate! verified)
              (throw t)))))))
  nil)

(defn- protected! [links id]
  (when-not (contains? links id) (throw (p/gone id))))

(defn- reserve! [owner slot id]
  (p/check-root! slot)
  (change! owner slot (fn [roots links]
                        (protected! links id)
                        (assoc roots slot id))))

(defn- release! [{:keys [active] :as owner} names]
  (let [slots (mapv p/check-root! names)]
    (change! owner nil (fn [roots _]
                         (when (some @active slots) (reject! ::busy))
                         (reduce dissoc roots slots)))))

(defn- links [{:keys [active verified] :as owner}]
  (locking active
    (let [[_ index prior] (checked owner nil)]
      (compare-and-set! verified prior index)
      (:parents index))))

(defn- includes? [owner tip id]
  (let [parents (links owner)]
    (protected! parents tip)
    (protected! parents id)
    (loop [v tip]
      (cond (= v id) true
            (nil? v) false
            :else (recur (get parents v))))))

(defn- view [owner id f]
  (access owner :shared
          #(do (protected! (links owner) id)
               (f (gen/open owner id)))))

(defn- write! [{:keys [active] :as owner} slot base f]
  (locking active
    (reserve! owner slot base)
    (swap! active conj slot))
  (try
    (let [original (gen/open owner base)
          writer (atom original)
          result (f writer)
          value @writer
          id (if (identical? value original) base (gen/seal! owner original value))]
      (change! owner nil (fn [roots _]
                           (when-not (= base (get roots slot)) (reject! ::lost-hold))
                           (assoc roots slot id)))
      [id result])
    (catch clojure.lang.ExceptionInfo e
      (if (= ::p/root-exists (:type (ex-data e)))
        (throw (ex-info "Write callback failed" {:type ::callback-failed} e))
        (throw e)))
    (finally (swap! active disj slot))))

(defn- scoped [owner]
  (p/checkpoint-config owner)
  owner)

(defrecord PrivateWorld [epoch kind backend store seed scope lifecycle active verified]
  Closeable
  (close [this]
    (access this :close #(do (invalidate! verified)
                             (backend/close! backend))))

  p/SystemIdentity
  (system-id [_] (str epoch))
  (system-type [_] (if (= :dataset kind) :stratum-dataset :stratum-index))
  (capabilities [_]
    {:snapshotable true :checkpoints true :retainable true :isolated-writes true
     :conditional-publication false})

  p/Snapshotable
  (snapshot-id [this] (access this :shared #(do (links this) seed)))
  (parent-ids [this] (p/snapshot-id this) #{})
  (as-of [this id] (view this id gen/detached))
  (as-of [this id _] (p/as-of this id))
  (snapshot-meta [this id]
    (access this :shared #(do (protected! (links this) id)
                              (gen/snapshot this id))))
  (snapshot-meta [this id _] (p/snapshot-meta this id))

  p/Checkpointable
  (-checkpoint-config [this options]
    (let [mode (:verification options :incremental)]
      (when-not (and (= {:exclusive? true} (dissoc options :verification))
                     (#{:incremental :full} mode))
        (throw (p/unsupported :scope "Require exclusive managed store ownership" {})))
      (access this :shared #(do (authority this) {:key scope :verification mode}))))
  (checkpoint-key [this] (:key (p/checkpoint-config this)))
  (checkpoint-id [this] (p/snapshot-id (scoped this)))
  (with-checkpoint [this id f] (view (scoped this) id f))

  p/Retainable
  (retain! [this root id] (access (scoped this) :shared #(reserve! this root id)))
  (release! [this names] (access (scoped this) :shared #(release! this names)))
  (root-names [this]
    (access (scoped this) :shared #(set (keys (dissoc (first (authority this)) :canonical)))))

  p/IsolatedWrites
  (write-at! [this root base f] (access (scoped this) :shared #(write! this root base f)))

  p/ConditionalPublication
  (publish! [_ _ _] (throw (p/unsupported :publish "Private Stratum worlds have a fixed seed" {})))
  (includes-checkpoint? [this tip id]
    (access (scoped this) :shared #(includes? this tip id))))

(defn- attach! [path epoch kind create? initial]
  (when-not (#{:index :dataset} kind) (reject! ::invalid-kind))
  (backend/attach!
   path epoch create?
   (fn [{:keys [store path] :as backend}]
     (let [marker (if create? (gen/seal! {:kind kind :store store} nil initial)
                      (k/get store registry nil {:sync? true}))
           scope [::v1 kind epoch path (:directory backend) marker]
           verified (atom nil)
           owner (assoc (->PrivateWorld epoch kind backend store marker scope
                                        (ReentrantReadWriteLock.) (atom #{}) verified)
                        :nodes (cache/attach-pss-handlers store))]
       (when create?
         (doseq [key [registry index-registry]]
           (k/assoc store key marker {:expected-revision k/absent :sync? true}))
         (install! owner k/absent {:canonical marker}))
       (k/add-write-hook! store ::verification
                          (fn [{:keys [key meta api-op]}]
                            (when-not (and (= :assoc api-op)
                                           (or (= key directory) (:immutable? meta)))
                              (invalidate! verified))))
       (links owner)
       (backend/recover! backend)
       owner))))

(defn index-dataset
  "Check a fresh array dataset's native null encoding before converting
   it to persistent column indexes. Use this before create! for raw data."
  [dataset]
  (gen/index-dataset dataset))

(defn create!
  "Enroll a new dedicated local directory from a fresh in-memory value."
  [path epoch kind initial]
  (attach! path epoch kind true initial))

(defn reopen!
  "Reacquire exclusive ownership and validate all live generations."
  [path epoch kind]
  (attach! path epoch kind false nil))

(defn- dead? [{:keys [::gen/nodes ::gen/columns refs]} key]
  (cond
    (uuid? key) (not (contains? nodes key))
    (and (vector? key) (= 3 (count key)) (uuid? (peek key)) (= :commits (second key)))
    (case (first key)
      :indices (not (contains? columns (peek key)))
      :datasets (not (contains? refs (peek key)))
      false)
    :else false))

(defn collect!
  "Sweep only after a complete cold verification under exclusive access."
  [{:keys [backend store verified] :as owner}]
  (access (scoped owner) :exclusive
          (fn []
            (invalidate! verified)
            (let [[roots rev] (authority owner)
                  live (rebuild owner roots)]
              (backend/recover! backend)
              (let [deleted (reduce (fn [n {:keys [key]}]
                                      (if (dead? live key)
                                        (do (k/dissoc store key {:sync? true}) (inc n))
                                        n))
                                    0 (k/keys store {:sync? true}))]
                (reset! verified (assoc live :revision rev))
                deleted)))))
