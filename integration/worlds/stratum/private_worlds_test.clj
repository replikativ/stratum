(ns stratum.private-worlds-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [org.replikativ.persistent-sorted-set.fressian :as pf]
            [stratum.dataset :as ds]
            [stratum.index :as idx]
            [stratum.private-worlds-model :as model]
            [stratum.storage :as storage]
            [stratum.yggdrasil.checkpoints :as world]
            [stratum.yggdrasil.generation :as gen]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.protocols :as p]))

(defn- scratch [f]
  (let [dir (io/file (System/getProperty "java.io.tmpdir") (str (random-uuid)))]
    (try (f (.getAbsolutePath dir) (random-uuid))
         (finally (doseq [file (reverse (file-seq dir))] (io/delete-file file true))))))

(defn- initial [kind]
  (case kind
    :index (idx/index-from-seq :int64 [0 1 2])
    :dataset (world/index-dataset
              (ds/make-dataset {:a (long-array [0 1 2])
                                :b (double-array [1.5 2.5 3.5])
                                :tag (into-array String ["a" "b" "a"])}))))

(defn- configure [raw] (p/with-checkpoints raw {:exclusive? true}))

(defn- value [v]
  (idx/idx-get (if (instance? stratum.dataset.StratumDataset v) (get-in (ds/columns v) [:a :index]) v) 0))

(defn- put [w n]
  (swap! w (fn [v]
             (if (instance? stratum.dataset.StratumDataset v)
               (-> v transient (ds/set-at! :a 0 n) persistent!)
               (idx/idx-set v 0 n))))
  :ok)

(defn- write-child [s slot base n]
  (let [[child result] (p/write-at! s slot base #(put % n))]
    (is (= :ok result))
    child))

(deftest provider-contract
  (doseq [kind [:index :dataset]]
    (testing (name kind)
      (scratch
       (fn [path epoch]
         (with-open [raw (world/create! path epoch kind (initial kind))]
           (let [s (configure raw)
                 strings ["base" "left" "right" "unapproved" "child"]]
             (compliance/test-checkpoint-contract s #(strings (value %)) #(put %1 (.indexOf strings %2)))
             (is (pos? (world/collect! s)))
             (is (zero? (world/collect! s))))))))))

(defn- compare-model [s {:keys [roots seed values] :as m}]
  (let [live (model/live m)]
    (is (= seed (p/checkpoint-id s)))
    (is (= (set (keys roots)) (p/root-names s)))
    (doseq [[id n] values]
      (if (contains? live id)
        (do (is (= n (p/with-checkpoint s id value)))
            (is (= (model/lineage m id) (set (filter #(p/includes-checkpoint? s id %) live)))))
        (is (thrown? Exception (p/retain! s "revive" id)))))))

(defn- model-trace [kind order]
  (scratch
   (fn [path epoch]
     (let [m (with-open [raw (world/create! path epoch kind (initial kind))]
               (let [s (configure raw)
                     seed (p/checkpoint-id s)
                     m (reduce (fn [m [slot parent n]]
                                 (let [base (get (:roots m) parent seed)
                                       child (write-child s slot base n)]
                                   (-> m
                                       (model/step [:reserve slot base])
                                       (model/step [:install slot child n]))))
                               (model/initial seed)
                               [["parent" nil 1] ["left" "parent" 2] ["right" "parent" 3]])
                     id (get-in m [:roots "left"])]
                 (p/retain! s "alias" id)
                 (model/step m [:reserve "alias" id])))]
       (with-open [raw (world/reopen! path epoch kind)]
         (let [s (configure raw)]
           (compare-model s m)
           (reduce (fn [m slot]
                     (let [next-m (model/step m [:release slot])]
                       (p/release! s [slot])
                       (compare-model s next-m)
                       (world/collect! s)
                       (compare-model s next-m)
                       next-m))
                   m order)))))))

(defn- orders [slots]
  (if (empty? slots)
    [[]]
    (for [slot slots
          rest-order (orders (disj slots slot))]
      (cons slot rest-order))))

(deftest histories-follow-the-model
  (doseq [kind [:index :dataset]
          order (orders #{"parent" "left" "right" "alias"})]
    (testing (pr-str kind order)
      (model-trace kind order))))

(deftest owner-scope
  (scratch
   (fn [path epoch]
     (let [raw (world/create! path epoch :index (initial :index))
           s (configure raw)
           a (p/checkpoint-id s)]
       (with-open [o raw]
         (is (thrown? Exception (p/with-checkpoints o)))
         (is (thrown? Exception (world/reopen! path epoch :index)))
         (is (thrown? Exception (world/create! path epoch :index (initial :index))))
         (is (thrown? Exception (storage/gc! (:store o))))
         (is (false? (p/supports-conditional-publication? s)))
         (is (thrown? Exception (p/publish! s a a)))
         (is (= [a :ok]
                (p/write-at! s "active" a (fn [_]
                                            (is (thrown? Exception (p/release! s ["active"])))
                                            (is (thrown? Exception (world/collect! s)))
                                            (is (thrown? Exception (.close o)))
                                            :ok))))
         (is (thrown? Exception (p/write-at! s "foreign" a #(reset! % (initial :index)))))
         (is (= #{"active" "foreign"} (p/root-names s))))
       (is (thrown? Exception (p/checkpoint-id s)))
       (is (thrown? Exception (world/reopen! path epoch :dataset)))
       (is (thrown? Exception (world/reopen! path (random-uuid) :index)))
       (with-open [o (world/reopen! path epoch :index)]
         (is (= a (p/checkpoint-id (configure o)))))))))

(deftest cold-corruption
  (doseq [kind [:dataset :index]]
    (scratch
     (fn [path epoch]
       (with-open [raw (world/create! path epoch kind
                                      (if (= kind :index)
                                        (idx/index-from-seq :int64 (range 850) {:chunk-size 8})
                                        (initial kind)))]
         (let [s (configure raw)
               store (:store s)
               a (p/checkpoint-id s)
               b (write-child s "b" a 10)
               c (write-child s "c" b 11)
               orphan (write-child s "orphan" a 30)
               snapshot (p/snapshot-meta s b)
               key (if (= :dataset kind)
                     [:indices :commits (get-in snapshot [:columns :tag :index-commit])]
                     (-> (k/get (:nodes s) (:pss-root snapshot) nil {:sync? true})
                         pf/node->map :addresses second))]
           (is (= 11 (p/with-checkpoint s c value)))
           (when (= kind :dataset)
             (is (= ["a" "b"] (get-in (p/as-of s c) [:columns :tag :dict])))
             (is (= [1.5 2.5 3.5] (get-in (p/as-of s c) [:columns :b :values]))))
           (p/release! s ["b" "orphan"])
           (is (some? key))
           (k/dissoc store key {:sync? true})
           (is (thrown? Exception (p/retain! s "new" a)))
           (is (thrown? Exception (world/collect! s)))
           (is (some? (gen/snapshot s orphan)) "No sweep after incomplete verification")))
       (is (thrown? Exception (world/reopen! path epoch kind)))))))

(deftest failures-and-verification-cost
  (scratch
   (fn [path epoch]
     (with-open [raw (world/create! path epoch :index (initial :index))]
       (let [s (configure raw)
             a (p/checkpoint-id s)
             seen (atom [])
             discover gen/discover
             save k/assoc]
         (with-redefs [gen/discover (fn [owner state id]
                                      (swap! seen conj id)
                                      (discover owner state id))]
           (let [tip (reduce (fn [parent n]
                               (let [slot (str "v" n)
                                     child (write-child s slot parent n)]
                                 (p/release! s [(str "v" (dec n))])
                                 child))
                             a (range 1 11))]
             (is (= 10 (count @seen)))
             (p/retain! s "alias" tip)
             (p/release! s ["alias"])
             (is (= 10 (count @seen)))
             (world/collect! s)
             (is (= 21 (count @seen)))
             (with-redefs [k/assoc (fn [store key v & options]
                                     (if (uuid? key)
                                       (throw (ex-info "node write failure" {}))
                                       (apply save store key v options)))]
               (is (thrown? Exception (write-child s "fault" tip 11))))
             (is (= 10 (p/with-checkpoint s tip value)))
             (is (contains? (p/root-names s) "fault"))
             (let [lost (atom nil)]
               (with-redefs [k/assoc (fn [store key v & options]
                                       (let [ack (apply save store key v options)
                                             id (get-in v [:roots "lost"])]
                                         (when (and id (not= tip id))
                                           (reset! lost id)
                                           (throw (ex-info "lost reply" {})))
                                         ack))]
                 (is (thrown? Exception (write-child s "lost" tip 12))))
               (is (= 12 (p/with-checkpoint s @lost value)))
               (is (p/includes-checkpoint? s @lost tip))))))))))

(deftest stale-transition
  (scratch
   (fn [path epoch]
     (with-open [raw (world/create! path epoch :dataset (initial :dataset))]
       (let [s (configure raw)
             base (p/checkpoint-id s)
             save k/assoc
             attempted (atom nil)]
         (with-redefs [k/assoc
                       (fn [store key v & options]
                         (when-let [id (get-in v [:roots "slot"])]
                           (when (not= base id)
                             (reset! attempted id)
                             ;; Competing root, fresh revision. An unguarded
                             ;; writer would silently drop this second reservation.
                             (save store key (assoc-in (k/get store key nil {:sync? true})
                                                       [:roots "contender"] base)
                                   {:sync? true})))
                         (apply save store key v options))]
           (is (thrown? Exception (write-child s "slot" base 3))))
         (is (uuid? @attempted))
         (is (= #{"slot" "contender"} (p/root-names s)))
         (is (thrown? Exception (p/retain! s "revive" @attempted)))
         (is (pos? (world/collect! s)))
         (is (= 0 (p/with-checkpoint s base value))))))))

(deftest strict-verification
  (scratch
   (fn [path epoch]
     (with-open [raw (world/create! path epoch :index (initial :index))]
       (let [s (p/with-checkpoints raw {:exclusive? true :verification :full})
             base (p/checkpoint-id s)
             address (:pss-root (p/snapshot-meta s base))
             read-key k/get]
         ;; Simulate a cold read miss without the owner's mutation hook.
         (with-redefs [k/get (fn [store key & args]
                               (when-not (= address key)
                                 (apply read-key store key args)))]
           (is (thrown? Exception (p/retain! s "guard" base))))
         (is (empty? (p/root-names s))))))))

(deftest unsafe-seed
  (doseq [[kind seed] [[:index (with-meta (initial :index) {:crypto-hash? true})]
                       [:dataset (ds/make-dataset {:raw (long-array [1])})]]]
    (scratch
     (fn [path epoch]
       (is (thrown? Exception (world/create! path epoch kind seed)))
       (is (thrown? Exception (world/reopen! path epoch kind)))))))

(deftest incremental-tree-read-cost
  (scratch
   (fn [path epoch]
     (with-open [raw (world/create! path epoch :index
                                    (idx/index-from-seq :int64 (range 850) {:chunk-size 8}))]
       (let [s (configure raw)
             load-key k/get
             seen (atom [])]
         (with-redefs [k/get (fn [store key & args]
                               (when (and (identical? store (:nodes s)) (uuid? key))
                                 (swap! seen conj key))
                               (apply load-key store key args))]
           (let [id (write-child s "tip" (p/checkpoint-id s) 88)]
             (is (= 88 (p/with-checkpoint s id value)))
             (is (= 2 (count @seen)) "One changed leaf and its parent")
             (reset! seen [])
             (world/collect! s)
             (is (= 6 (count @seen) (count (set @seen))) "One cold verification per distinct live node"))))))))

(deftest stale-native-parent
  (scratch
   (fn [path epoch]
     (with-open [raw (world/create! path epoch :index (initial :index))]
       (let [s (configure raw)
             a (p/checkpoint-id s)
             b (write-child s "b" a 1)
             seal gen/seal!]
         (with-redefs [gen/seal! (fn [owner _ _]
                                   (let [stale (gen/open owner a)]
                                     (seal owner stale (idx/idx-set stale 0 2))))]
           (is (thrown? Exception (write-child s "c" b 2))))
         (p/release! s ["b"])
         (is (pos? (world/collect! s)))
         (is (= 1 (p/with-checkpoint s b value))))))))

(deftest checked-null-import
  (let [dataset #(ds/make-dataset {:n %})]
    (doseq [column [{:type :int64 :data (long-array [7 8]) :validity (long-array [1])}
                    {:type :int64 :data (long-array [Long/MIN_VALUE])}
                    {:type :float64 :data (double-array [Double/NaN]) :nullable? false}
                    {:type :int64 :data (long-array [Long/MIN_VALUE]) :no-sentinel-null? true}]]
      (is (thrown-with-msg? Exception #"sentinel nulls" (world/index-dataset (dataset column)))))
    (doseq [flags [{:validity (long-array [1])} {:no-sentinel-null? true} {:nullable? false}]]
      (scratch
       (fn [path epoch]
         (let [col (merge {:type :int64 :source :index :index (initial :index)} flags)]
           (is (thrown-with-msg? Exception #"sentinel nulls"
                                 (world/create! path epoch :dataset (dataset col))))))))
    (scratch
     (fn [path epoch]
       (let [value (world/index-dataset
                    (ds/make-dataset {:i (long-array [42 Long/MIN_VALUE])
                                      :f (double-array [1.5 Double/NaN])
                                      :s (into-array String ["yes" nil])
                                      :from (long-array [Long/MIN_VALUE 10])
                                      :to (long-array [10 Long/MAX_VALUE])}
                                     {:metadata {:bitemporal {:valid {:from-col :from :to-col :to}}}}))]
         (with-open [o (world/create! path epoch :dataset value)] (is (uuid? (p/snapshot-id o))))
         (with-open [o (world/reopen! path epoch :dataset)]
           (let [s (configure o)]
             (p/with-checkpoint
               s (p/checkpoint-id s)
               (fn [ds]
                 (doseq [name [:i :f :s]]
                   (let [index (get-in (ds/columns ds) [name :index])]
                     (is (= [1] (vec (:validity (idx/idx-materialize-to-array-with-validity index)))))))
                 (is (false? (:nullable? (ds/column ds :from))))
                 (is (= Long/MIN_VALUE (idx/idx-get (:index (ds/column ds :from)) 0))))))))))))
