(ns stratum.query.projection
  "Primitive scan projections. A selection contains offsets within one source batch.
   Gather payload only after all predicates have narrowed the selection, then order
   the compacted columns by a permutation of their row positions."
  (:require [stratum.chunk :as chunk]
            [stratum.index :as idx]
            [stratum.query.columns :as cols]
            [stratum.query.execution :as x]
            [stratum.query.group-by :as gb])
  (:import [clojure.lang PersistentArrayMap]
           [java.util Arrays BitSet]
           [stratum.index ChunkEntry]
           [stratum.internal ProjectionOps]))

(set! *warn-on-reflection* true)

(def ^:dynamic *enabled* true)

(def ^:private comparison-ops
  {:lt ProjectionOps/LT :lte ProjectionOps/LTE :gt ProjectionOps/GT :gte ProjectionOps/GTE
   :eq ProjectionOps/EQ :neq ProjectionOps/NEQ :range ProjectionOps/RANGE})

(def ^:private null-ops
  {:is-null ProjectionOps/IS_NULL :is-not-null ProjectionOps/IS_NOT_NULL})

(defn- primitive-column? [{:keys [type data index axis-kw no-sentinel-null?]}]
  (and (not axis-kw)
       (not no-sentinel-null?)
       (case type
         :int64 (or index (instance? (Class/forName "[J") data))
         :float64 (or index (instance? (Class/forName "[D") data))
         false)))

(defn- predicate-kind [columns [name op a b]]
  (let [{:keys [type dict] :as column} (get columns name)]
    (when (primitive-column? column)
      (cond
        (and (= :in op) dict (set? a) (every? #(or (nil? %) (string? %)) a))
        :dictionary

        (contains? null-ops op)
        type

        (and (contains? comparison-ops op)
             (number? a)
             (or (not= op :range) (number? b)))
        type))))

(defn supports-predicates? [columns preds]
  (every? #(predicate-kind columns %) preds))

(defn- prepare-predicate [columns [name op a b :as pred]]
  (when-let [type (predicate-kind columns pred)]
    (if (= :dictionary type)
      (let [codes (BitSet.)]
        (doseq [[i label] (map-indexed vector (:dict (get columns name)))
                :when (and (some? label) (contains? a label))]
          (.set codes (int i)))
        {:name name :codes codes})
      {:name name :type type :op (or (get comparison-ops op) (get null-ops op))
       :lo (if (number? a) (double a) 0.0) :hi (if (= op :range) (double b) 0.0)})))

(defn- scan-layout [columns length]
  (cond
    (every? :data (vals columns))
    {:lengths (mapv #(min idx/DEFAULT_CHUNK_SIZE (- length %))
                    (range 0 length idx/DEFAULT_CHUNK_SIZE))}

    (every? #(and (:index %) (not (:data %))) (vals columns))
    (let [_ (binding [cols/*query-column-refs* nil]
              (cols/check-memory-budget! columns))
          entries (into {}
                        (map (fn [[k col]] [k (gb/collect-chunk-entries (:index col))]))
                        columns)
          chunk-lengths (fn [chunks] (mapv #(chunk/chunk-length (.chunk ^ChunkEntry %)) chunks))
          lengths (chunk-lengths (val (first entries)))]
      ;; Independently updated or imported indices may partition the rows differently.
      (when (and (= length (reduce + lengths))
                 (every? #(= lengths (chunk-lengths %)) (vals entries)))
        {:lengths lengths :entries entries}))))

(defn- batch-array [columns entries name batch]
  (if entries
    (gb/chunk-array (nth (get entries name) batch))
    (:data (get columns name))))

(defn- filter-batch
  [columns entries predicates batch offset length]
  (if (empty? predicates)
    [length nil]
    (let [rows (int-array length)
          _ (ProjectionOps/identity rows length)
          n (reduce (fn [n {:keys [name type op lo hi codes]}]
                      (if (zero? (long n))
                        (reduced 0)
                        (let [values (batch-array columns entries name batch)]
                          (cond
                            codes (ProjectionOps/filterDictionary rows n values offset codes)
                            (= :int64 type) (ProjectionOps/filterLong rows n values offset op lo hi)
                            :else (ProjectionOps/filterDouble rows n values offset op lo hi)))))
                    length predicates)]
      [n (when (< (long n) (long length)) (Arrays/copyOf rows (int n)))])))

(defn- scan-selection [columns {:keys [lengths entries]} predicates surviving]
  (let [surviving (when surviving (set surviving))]
    (loop [batch 0, start 0, selections [], size 0]
      (if (< batch (count lengths))
        (let [length (long (nth lengths batch))
              offset (if entries 0 start)]
          (if (and surviving (not (contains? surviving batch)))
            (recur (inc batch) (+ start length) selections size)
            (let [[n rows] (filter-batch columns entries predicates batch offset length)
                  n (long n)]
              (recur (inc batch) (+ start length)
                     (if (zero? n) selections (conj selections [batch offset n rows size]))
                     (+ size n)))))
        [selections size]))))

(defn- gather-column [columns entries name selections size]
  (let [column (get columns name)
        target (if (= :int64 (:type column)) (long-array size) (double-array size))]
    (doseq [[batch offset length rows start] selections]
      (ProjectionOps/gather (batch-array columns entries name batch) offset rows length target start))
    (assoc column :data target)))

(defn- dictionary-ranks ^ints [dict]
  (when dict
    (let [labels (vec dict)
          ranks (int-array (count labels))]
      (doseq [[rank code] (map-indexed vector (sort-by labels (range (count labels))))]
        (aset ranks (int code) (int rank)))
      ranks)))

(defn order-permutation
  "Stable order of the row positions in a compacted projection."
  ^ints [columns order size]
  (when (and (seq order) (> (long size) 1))
    (let [keys (mapv (comp columns first) order)]
      (ProjectionOps/sort (object-array (map :data keys))
                          (object-array (map (fn [{:keys [dict]}]
                                               (when dict
                                                 (if (<= (count dict) size)
                                                   (dictionary-ranks dict)
                                                   dict)))
                                             keys))
                          (boolean-array (map #(= :desc (second %)) order))
                          size))))

(defn- result-rows [items columns ^ints permutation lo hi]
  (let [keys (object-array (map :name items))
        sources (object-array (map (comp columns :ref) items))
        width (alength keys)]
    (with-meta
      (mapv (fn [position]
              (let [i (if permutation (aget permutation (int position)) (long position))
                    pairs (object-array (* 2 width))]
                (dotimes [j width]
                  (let [column (aget sources j)
                        k (* 2 j)]
                    (aset pairs k (aget keys j))
                    (aset pairs (inc k) (x/aget-col-decoded (:data column) column i))))
                (PersistentArrayMap. pairs)))
            (range lo hi))
      {::column-names (vec keys)})))

(defn- result-columns [items columns ^ints permutation lo hi size]
  (let [length (- hi lo)
        indices (when permutation
                  (if (and (zero? lo) (= hi size))
                    permutation
                    (Arrays/copyOfRange permutation (int lo) (int hi))))]
    (into {:n-rows length}
          (map (fn [{:keys [name ref]}]
                 (let [{:keys [data type]} (get columns ref)]
                   [name (if (and (nil? permutation) (zero? lo) (= hi size))
                           data
                           (let [output (if (= type :int64) (long-array length) (double-array length))]
                             (ProjectionOps/gather data (if permutation 0 lo) indices length output 0)
                             output))])))
          items)))

(defn- check-payload-budget! [size width ordered? columnar?]
  (let [copies (if (and ordered? columnar?) 2 1)
        estimated-bytes (* size (+ (* width 8 copies) (if ordered? 12 4)))
        max-heap (.maxMemory (Runtime/getRuntime))]
    (when (> estimated-bytes (* 0.7 max-heap))
      (throw (ex-info "Selected columns and ordering exceed the heap budget"
                      {:estimated-bytes estimated-bytes :available-bytes max-heap})))))

(defn try-projection
  "Execute direct primitive column projections over one aligned scan.
   Return nil when the general executor must handle the query."
  [items {:keys [columns length preds surviving-chunks]} specs limit offset columnar?]
  (let [aliases (into {} (map (juxt :name :ref)) items)
        order (mapv (fn [spec]
                      (let [[name dir] (if (vector? spec) spec [spec :asc])]
                        [(get aliases name) dir]))
                    specs)]
    (when (and (<= 0 (long length) Integer/MAX_VALUE)
               (seq items)
               (= (count items) (count aliases))
               (not (contains? aliases :n-rows))
               (every? keyword? (vals aliases))
               (every? (fn [[col dir]] (and col (contains? #{nil :asc :desc} dir))) order)
               (or (seq preds) (seq order)))
      (let [prepared (mapv #(prepare-predicate columns %) preds)
            sources (select-keys columns (into (set (vals aliases)) (map first preds)))]
        (when (and (every? some? prepared)
                   (every? #(primitive-column? (get sources %)) (vals aliases)))
          (when-let [{:keys [entries] :as layout} (scan-layout sources length)]
            (let [[selections size] (scan-selection sources layout prepared surviving-chunks)
                  names (set (vals aliases))
                  _ (check-payload-budget! size (count names) (seq order) columnar?)
                  columns (into {} (map (fn [name] [name (gather-column sources entries name selections size)]))
                                names)
                  lo (min size (max 0 (long (or offset 0))))
                  hi (if limit (+ lo (min (- size lo) (max 0 (long limit)))) size)
                  permutation (when (< lo hi) (order-permutation columns order size))]
              (if columnar?
                (result-columns items columns permutation lo hi size)
                (result-rows items columns permutation lo hi)))))))))
