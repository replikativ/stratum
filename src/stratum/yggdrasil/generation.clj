(ns ^:no-doc stratum.yggdrasil.generation
  "Native values and their complete storage footprint. Validation reads
   Konserve directly, bypassing the writer's node cache."
  (:require [konserve.core :as k]
            [org.replikativ.persistent-sorted-set.fressian :as pf]
            [stratum.cached-storage :as cache]
            [stratum.chunk :as chunk]
            [stratum.dataset :as ds]
            [stratum.index :as idx]
            [stratum.storage :as storage]
            [yggdrasil.protocols :as p])
  (:import [org.replikativ.persistent_sorted_set Branch Leaf]
           [stratum.dataset StratumDataset]
           [stratum.index PersistentColumnIndex]))

(defn- require! [ok id]
  (when-not ok (throw (p/gone id))))

(defn- measure [store marks address datatype path]
  (require! (and (uuid? address) (not (contains? path address))) address)
  (if-let [[dt n] (get marks address)]
    (do (require! (= dt datatype) address)
        [marks n])
    (let [node (k/get store address nil {:sync? true})
          _ (require! (or (instance? Leaf node) (instance? Branch node)) address)
          {:keys [keys addresses]} (pf/node->map node)
          [next-marks n]
          (if (instance? Leaf node)
            [marks
             (reduce (fn [rows {:keys [chunk stats]}]
                       (require! (and (= datatype (chunk/chunk-datatype chunk))
                                      (= (:count stats) (chunk/chunk-length chunk))) address)
                       (+ rows (:count stats))) 0 keys)]
            (do
              (require! (and (seq addresses) (= (count addresses) (count keys))) address)
              (reduce (fn [[acc rows] child]
                        (let [[updated n] (measure store acc child datatype (conj path address))]
                          [updated (+ rows n)]))
                      [marks 0] addresses)))]
      [(assoc next-marks address [datatype n]) n])))

(defn- verify-index [{:keys [nodes]} state id type rows snapshot]
  (let [{:keys [commit-id pss-root total-length datatype metadata]}
        snapshot]
    (require! (and (uuid? id) (= id commit-id) (not (:crypto-hash? metadata))
                   (#{:int64 :float64} datatype) (= datatype type) (= total-length rows)) id)
    (let [[marks n] (measure nodes (::nodes state) pss-root datatype #{})]
      (require! (= n rows) id)
      (-> state (assoc ::nodes marks) (update ::columns conj id)))))

(defn snapshot [{:keys [kind store]} id]
  (or (if (= kind :index)
        (storage/load-index-commit store id)
        (storage/load-dataset-commit store id))
      (throw (p/gone id))))

(defn discover [{:keys [kind seed] :as owner} state id]
  (let [{:keys [parents columns row-count schema metadata dataset-id datatype total-length]
         :as s} (snapshot owner id)]
    (require! (and (set? parents)
                   (if (= id seed) (empty? parents)
                       (and (= 1 (count parents)) (uuid? (first parents))))) id)
    [(first parents)
     (if (= :index kind)
       (verify-index owner state id datatype total-length s)
       (do
         (require! (and (= id dataset-id) (not (:crypto-hash? metadata))
                        (map? columns) (seq columns) (= (set (keys schema)) (set (keys columns)))
                        (nat-int? row-count)) id)
         (reduce-kv (fn [acc name {:keys [index-commit type dict dict-type]}]
                      (require! (and (= type (get-in s [:schema name :type]))
                                     (if dict (and (vector? dict) dict-type) (nil? dict-type))) id)
                      (verify-index owner acc index-commit type row-count
                                    (storage/load-index-commit (:store owner) index-commit)))
                    state columns)))]))

(defn open [{:keys [kind store] :as owner} id]
  (if (= kind :index)
    ;; Native restore returns the snapshot's *input* metadata. Recording
    ;; this exact commit makes the next sync name its immediate parent.
    (let [s (snapshot owner id)]
      (with-meta (idx/restore-index-from-snapshot s store)
        (assoc-in (:metadata s) [:commit :id] id)))
    (ds/open-generation store id)))

(defn- reject! [] (throw (p/unsupported :generation "Invalid or foreign generation" {})))

(defn- check-index! [original value]
  (when-not (and (instance? PersistentColumnIndex value)
                 (not (:crypto-hash? (meta value)))
                 (= (:commit (meta original)) (:commit (meta value)))
                 (identical? (when original (idx/idx-storage original)) (idx/idx-storage value))
                 (or (nil? original) (= (idx/idx-datatype original) (idx/idx-datatype value))))
    (reject!)))

(defn- same-validity? [expected supplied n]
  ;; Ignore padding beyond the last row. nil is the all-valid fast path.
  (or (and (nil? expected) (nil? supplied))
      (and (or (nil? supplied)
               (and (instance? (Class/forName "[J") supplied)
                    (= (chunk/bitmap-entry-count n) (alength ^longs supplied))))
           (loop [i 0]
             (cond
               (= i n) true
               (= (or (nil? expected) (chunk/validity-row-valid? expected i))
                  (or (nil? supplied) (chunk/validity-row-valid? supplied i))) (recur (inc i))
               :else false)))))

(defn- check-null-encoding! [value]
  (let [axes (ds/bitemporal-config value)]
    (doseq [[name {:keys [type data validity no-sentinel-null? nullable? axis-kw]}] (ds/columns value)]
      (let [{:keys [from-col to-col]} (get axes axis-kw)
            axis? (and axis-kw (or (= name from-col) (= name to-col)))]
        ;; The native snapshot re-derives axis tags from dataset metadata.
        ;; Ordinary columns can only re-derive nulls from sentinel bytes.
        (when (or no-sentinel-null?
                  (and (false? nullable?) (not axis?))
                  (if data
                    (let [n (ds/row-count value)]
                      (not (or (and axis? (nil? validity))
                               (same-validity? (chunk/scan-validity data type n) validity n))))
                    (some? validity)))
          (throw (p/unsupported :null-encoding
                                "Use native sentinel nulls. Re-encode explicit validity before indexing."
                                {:column name})))))))

(defn index-dataset [value]
  ;; ensure-indexed drops a raw bitmap. Check it before that information
  ;; disappears, including a caller's all-valid interpretation of sentinel bytes.
  (check-null-encoding! value)
  (ds/ensure-indexed value))

(defn- check-dataset! [original value]
  (when-not (and (instance? StratumDataset value)
                 (not (:crypto-hash? (ds/metadata value)))
                 (= (:commit-info original) (:commit-info value))
                 (seq (ds/columns value))
                 (or (nil? original) (and (= (ds/ds-name original) (ds/ds-name value))
                                          (= (ds/schema original) (ds/schema value)))))
    (reject!))
  (check-null-encoding! value)
  (doseq [[name {:keys [index type]}] (ds/columns value)]
    (check-index! (when original (get-in (ds/columns original) [name :index])) index)
    (when-not (and (= type (idx/idx-datatype index)) (= (ds/row-count value) (idx/idx-length index)))
      (reject!))))

(defn seal! [{:keys [kind store]} original value]
  (binding [cache/*synchronous-flush?* true
            idx/*defer-flush?* false
            storage/*skip-commit-write?* false]
    (case kind
      :index (do (check-index! original value)
                 (-> (idx/idx-sync! value store) meta :commit :id))
      :dataset (do (check-dataset! original value)
                   (ds/generation-id (ds/seal-generation! value store))))))

(defn- values [index]
  (mapv #(idx/idx-get index %) (range (idx/idx-length index))))

(defn detached [value]
  (if (instance? PersistentColumnIndex value)
    {:datatype (idx/idx-datatype value) :values (values value)}
    {:name (ds/ds-name value) :schema (ds/schema value)
     :row-count (ds/row-count value) :metadata (ds/metadata value)
     :columns (into {} (map (fn [[name column]]
                              [name (cond-> (-> (select-keys column [:type :dict-type :temporal-unit])
                                                (assoc :values (values (:index column))))
                                      (:dict column) (assoc :dict (vec (:dict column))))]))
                    (ds/columns value))}))
