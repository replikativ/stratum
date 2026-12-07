(ns stratum.tablecloth
  "Tablecloth integration for Stratum - protocol extensions for seamless interop.

   This namespace extends StratumDataset with tech.ml.dataset protocols, enabling
   direct use with tablecloth without conversion at callsites.

   Protocol implementations:
   - PDataset: is-dataset?, column, rows, rowvecs
   - PRowCount, PColumnCount: counting
   - PMissing: missing value tracking (NaN/Long.MIN_VALUE sentinels)
   - PSelectColumns, PSelectRows: selection operations

   Usage:
     (require '[stratum.dataset :as dataset] '[stratum.tablecloth])
     (require '[tablecloth.api :as tc])

     (def ds (dataset/make-dataset {:x (double-array [1 2 3])}))
     (tc/info ds)                    ;; Works directly!
     (tc/select-columns ds [:x])     ;; No conversion needed!

   Row selections and non-empty column projections return StratumDataset.

   NOTE: The old make-dataset/arrays->dataset wrappers have been removed.
   Use stratum.dataset/make-dataset or stratum.csv/from-csv instead."
  (:require [stratum.index :as idx]
            [stratum.chunk :as chunk]
            [stratum.dataset :as dataset]
            [stratum.column :as column]
            [org.replikativ.persistent-sorted-set :as pss]
            [tech.v3.dataset :as ds]
            [tech.v3.dataset.protocols :as ds-proto]
            [tech.v3.dataset.impl.dataset :as ds-impl]
            [tech.v3.dataset.impl.column :as col-impl]
            [tech.v3.datatype :as dtype]
            [tech.v3.datatype.datetime.packing]
            [tech.v3.datatype.protocols :as dtype-proto])
  (:import [java.time Instant LocalDate]
           [java.util LinkedHashMap List]
           [clojure.lang IFn$LO]
           [org.roaringbitmap RoaringBitmap]
           [stratum.dataset StratumDataset]
           [stratum.index ChunkEntry]
           [tech.v3.dataset.impl.dataset Dataset]
           [tech.v3.dataset.impl.column Column]
           [tech.v3.datatype Buffer DoubleReader FastStruct LongReader ObjectReader]))

(set! *warn-on-reflection* true)

;; ============================================================================
;; Protocol: Polymorphic Dataset Interface for Query Engine
;; ============================================================================

(defprotocol IStratumDataset
  "Protocol for dataset sources that can be used in Stratum queries.
   Enables polymorphic dispatch in query.execute without explicit conversion."

  (ds-column-names [ds]
    "Return sequence of column names (keywords).")

  (ds-column-data [ds col-name]
    "Return column data for query execution.
     Should return PersistentColumnIndex (zero-copy) or array (long[]/double[]).
     Query engine will call encode-column on the result.")

  (ds-row-count [ds]
    "Return total number of rows in dataset.")

  (ds-column-type [ds col-name]
    "Return column datatype: :int64 or :float64.")

  (ds-has-index? [ds col-name]
    "Return true if column is backed by PersistentColumnIndex (zero-copy available).")

  (ds-chunk-stats [ds col-name]
    "Return sequence of ChunkStats for zone map optimization.
     Returns nil if column is not indexed (no zone maps available)."))

;; ============================================================================
;; Bidirectional Support: tech.ml.Dataset → Stratum Query Engine
;; ============================================================================

(defn- tech-column->stratum
  "Convert tech.ml.dataset Column to Stratum column format.

   Zero-copy when Column is backed by primitive array (most common case).
   Falls back to materialization for native buffers or computed columns.

   Returns: {:type :int64|:float64 :data array}"
  [^Column col]
  (let [data (.data col)
        dtype (dtype-proto/elemwise-datatype col)
        packed-unit ({:packed-instant :micros :packed-milli-instant :millis} dtype)]
    (cond
      packed-unit
      (let [^Buffer reader (dtype/->reader data)
            ^RoaringBitmap missing (ds-proto/missing col)
            values (long-array (.lsize reader))]
        (dotimes [i (alength values)]
          (aset values i (if (.contains missing i) Long/MIN_VALUE (.readLong reader i))))
        (assoc (column/encode-column values) :temporal-unit packed-unit))

      ;; Zero-copy path: Column backed by double array
      (instance? (Class/forName "[D") data)
      {:type :float64 :data data}

      ;; Zero-copy path: Column backed by long array
      (instance? (Class/forName "[J") data)
      {:type :int64 :data data}

      ;; String column: Convert to String array
      ;; Return raw String[] which encode-column will dict-encode
      (or (= dtype :string) (= dtype :text))
      (let [n (long (count col))
            ^"[Ljava.lang.String;" str-array (make-array String n)]
        (dotimes [i n]
          (aset str-array i (some-> (nth col i) str)))
        ;; Return raw array - will be passed through encode-column
        str-array)

      ;; Fallback: Materialize to array (native buffers, computed columns, etc.)
      :else
      (let [arr (dtype/make-container :java-array dtype col)]
        {:type (if (= dtype :float64) :float64 :int64)
         :data arr}))))

;; Extend IDataset protocol to tech.ml.Dataset for bidirectional support
(extend-protocol dataset/IDataset
  Dataset

  (ds-name [ds]
    (or (:name (meta ds)) "tech.ml.dataset"))

  (metadata [ds]
    (meta ds))

  (row-count [ds]
    (ds/row-count ds))

  (column-names [ds]
    (vec (ds/column-names ds)))

  (schema [_ds]
    ;; tech.ml.dataset doesn't have explicit schema
    ;; Could infer from column types if needed
    {})

  (columns [ds]
    "Convert tech.ml.dataset columns to Stratum format.
     Zero-copy when columns are array-backed."
    (into {}
          (map (fn [col-name]
                 (let [col (ds/column ds col-name)
                       col-data (tech-column->stratum col)]
                   ;; Pass through encode-column to handle String[] dict-encoding
                   [col-name (column/encode-column col-data)])))
          (ds/column-names ds)))

  (column [ds col-name]
    (when-let [col (ds/column ds col-name)]
      (column/encode-column (tech-column->stratum col))))

  (column-type [ds col-name]
    (when-let [col (ds/column ds col-name)]
      (let [dtype (dtype-proto/elemwise-datatype col)]
        (if (= dtype :float64) :float64 :int64))))

  (has-index? [_ds _col-name]
    ;; tech.ml.dataset doesn't use PersistentColumnIndex
    false)

  (chunk-stats [_ds _col-name]
    ;; tech.ml.dataset doesn't have zone maps
    nil))

(defn- raw-reader
  ^Buffer [{:keys [data index type]}]
  (if data
    (dtype/->reader data)
    (let [n (idx/idx-length index)]
      (case type
        :float64
        (reify DoubleReader
          (lsize [_] n)
          (readDouble [_ i] (idx/idx-get-double index i)))

        :int64
        (reify LongReader
          (lsize [_] n)
          (readLong [_ i] (idx/idx-get-long index i)))))))

(defn- add-missing!
  [^RoaringBitmap missing ^longs validity ^long offset ^long length]
  (when validity
    (dotimes [word (alength validity)]
      (let [start (+ offset (* 64 word))
            end (+ offset length)]
        (loop [bits (bit-not (aget validity word))]
          (when-not (zero? bits)
            (let [row (+ start (Long/numberOfTrailingZeros bits))]
              (when (< row end)
                (.add missing (unchecked-int row))
                (recur (bit-and bits (unchecked-dec bits)))))))))))

(defn- column-missing
  ^RoaringBitmap [{:keys [data index type validity nullable? no-sentinel-null? axis-kw]}]
  (let [missing (RoaringBitmap.)]
    (cond
      axis-kw
      nil

      (and index (nil? data))
      (let [parquet? (= :parquet (:source (meta index)))]
        (loop [entries (seq (pss/slice (idx/idx-tree index) nil nil)) offset 0]
          (when-let [^ChunkEntry entry (first entries)]
            (let [col-chunk (.chunk entry)
                  n (long (chunk/chunk-length col-chunk))
                  null-count (:null-count (.stats entry))]
              (cond
                ;; A footer with zero physical nulls may still contain a
                ;; Stratum sentinel. All-null row groups can skip decoding.
                (and parquet? (= null-count n)) (.add missing (long offset) (+ offset n))
                :else (let [bits (if (chunk/col-transient? col-chunk)
                                   (chunk/scan-validity (chunk/chunk-data col-chunk) type n)
                                   (chunk/chunk-validity col-chunk))]
                        (add-missing! missing bits offset n)))
              (recur (next entries) (+ offset n))))))

      (#{:int64 :float64} type)
      (add-missing! missing
                    (or validity
                        (when (and (not no-sentinel-null?) (not= false nullable?))
                          (:validity (column/encode-column data))))
                    0 (java.lang.reflect.Array/getLength data))

      :else
      (dotimes [i (alength ^objects data)]
        (when (nil? (aget ^objects data i))
          (.add missing i))))
    missing))

(defn- decode-epoch [unit ^long v]
  (case unit
    :micros (Instant/ofEpochSecond (quot v 1000000) (* (rem v 1000000) 1000))
    :millis (Instant/ofEpochMilli v)
    :days (LocalDate/ofEpochDay v)
    :seconds (Instant/ofEpochSecond v)
    :nanos (Instant/ofEpochSecond (quot v 1000000000) (rem v 1000000000))))

(defn- dictionary-value [dict ^long code]
  (if (instance? List dict)
    (.get ^List dict (int code))
    (aget ^"[Ljava.lang.String;" dict (int code))))

(defn- temporal-reader
  ^Buffer [^Buffer raw ^RoaringBitmap missing unit]
  (let [n (.lsize raw)]
    (case unit
      (:micros :millis)
      (let [datatype (if (= unit :micros) :packed-instant :packed-milli-instant)]
        (reify Buffer
          (lsize [_] n)
          (elemwiseDatatype [_] datatype)
          (readLong [_ i]
            (if (.contains missing (unchecked-int i))
              Long/MIN_VALUE
              (.readLong raw i)))
          (readObject [_ i]
            (when-not (.contains missing (unchecked-int i))
              (decode-epoch unit (.readLong raw i))))))

      (:days :nanos :seconds)
      (reify ObjectReader
        (lsize [_] n)
        (elemwiseDatatype [_] (if (= unit :days) :local-date :instant))
        (readObject [_ i]
          (when-not (.contains missing (unchecked-int i))
            (decode-epoch unit (.readLong raw i)))))

      raw)))

(defn- stratum-column->tech
  ^Column [col-name {:keys [data index dict temporal-unit axis-kw] :as column}]
  (let [raw (raw-reader column)
        missing (column-missing column)
        values (cond
                 dict
                 (let [n (.lsize raw)]
                   (reify ObjectReader
                     (lsize [_] n)
                     (elemwiseDatatype [_] :string)
                     (readObject [_ i]
                       (when-not (.contains missing (unchecked-int i))
                         (dictionary-value dict (.readLong raw i))))))

                 ;; Bitemporal axes use the full long range for open bounds.
                 (and temporal-unit (not axis-kw)) (temporal-reader raw missing temporal-unit)
                 :else (or data raw))
        metadata (cond-> {:name col-name}
                   index (assoc :stratum/index index)
                   dict (assoc :categorical? true))]
    (col-impl/construct-column missing values metadata)))

(extend-type StratumDataset
  dataset/ColumnView
  (column-view [_ col-name col-data] (stratum-column->tech col-name col-data)))

(defn ->tech-dataset
  "Wrap a Stratum dataset as a tech.ml.dataset, sharing arrays and indices.
   Dictionary strings and temporal objects are decoded on read.
   Create a fresh view after any edit to a transient dataset."
  [ds]
  (ds-impl/construct-dataset (mapv val (seq ds)) (meta ds)))

(defn- null-sentinel? [type value]
  (case type
    :int64 (= Long/MIN_VALUE (long value))
    :float64 (Double/isNaN (double value))
    false))

(defn- indexed-cell [index type axis-kw]
  (let [parquet? (= :parquet (:source (meta index)))]
    (fn [^long row]
      (let [[^ChunkEntry entry offset] (pss/get-nth (idx/idx-tree index) row)
            col-chunk (.chunk entry)]
        (when-not (and parquet? (not axis-kw)
                       (= (:null-count (.stats entry)) (chunk/chunk-length col-chunk)))
          (let [;; Parquet and transient chunks derive validity from sentinels.
                ;; Asking for a Parquet bitmap here would scan the entire group.
                sentinel? (and (not axis-kw) (or parquet? (chunk/col-transient? col-chunk)))
                validity (when-not (or axis-kw sentinel?)
                           (chunk/chunk-validity col-chunk))]
            (when (or (nil? validity) (chunk/validity-row-valid? validity offset))
              (let [value (case type
                            :int64 (chunk/read-long col-chunk offset)
                            :float64 (chunk/read-double col-chunk offset))]
                (when-not (and sentinel? (null-sentinel? type value))
                  value)))))))))

(defn- column-cell
  [{:keys [data index type validity nullable? no-sentinel-null? dict temporal-unit axis-kw]
    :as col}]
  (let [^IFn$LO read-cell
        (if data
          (let [raw (raw-reader col)
                validity (when-not axis-kw validity)
                sentinel? (and (not axis-kw) (nil? validity) (not no-sentinel-null?)
                               (not= false nullable?))]
            (fn [^long row]
              (when (or (nil? validity) (chunk/validity-row-valid? validity row))
                (let [value (.readObject raw row)]
                  (when-not (and sentinel? (null-sentinel? type value))
                    value)))))
          (indexed-cell index type axis-kw))]
    (cond
      dict (fn [^long row]
             (when-some [code (.invokePrim read-cell row)]
               (dictionary-value dict code)))
      (and (not axis-kw) (#{:micros :millis :days :seconds :nanos} temporal-unit))
      (fn [^long row]
        (when-some [value (.invokePrim read-cell row)]
          (decode-epoch temporal-unit value)))
      :else read-cell)))

(defn- rowvecs
  ^Buffer [ds options]
  (let [columns (dataset/columns ds)
        cells (mapv column-cell (vals columns))
        n-cols (count cells)
        n-rows (if (seq columns) (dataset/row-count ds) 0)
        copying? (get options :copying? true)]
    (reify ObjectReader
      (lsize [_] n-rows)
      (readObject [_ row]
        (when (or (neg? row) (>= row n-rows))
          (throw (IndexOutOfBoundsException. (str row))))
        (if copying?
          (mapv (fn [^IFn$LO cell] (.invokePrim cell row)) cells)
          (reify ObjectReader
            (lsize [_] n-cols)
            (readObject [_ i]
              (.invokePrim ^IFn$LO (nth cells i) row))))))))

(defn- rows
  ^Buffer [ds options]
  (let [values (rowvecs ds options)
        names (vec (keys (dataset/columns ds)))
        all-keys (LinkedHashMap.)
        nil-missing? (:nil-missing? options)]
    (dotimes [i (count names)]
      (.put all-keys (nth names i) i))
    (reify ObjectReader
      (lsize [_] (.lsize values))
      (readObject [_ row]
        (let [row-values (.readObject values row)
              keys (if nil-missing?
                     all-keys
                     (reduce-kv (fn [^LinkedHashMap keys i name]
                                  (if (nil? (nth row-values i))
                                    (let [^LinkedHashMap keys (if (identical? keys all-keys)
                                                               (.clone all-keys)
                                                               keys)]
                                      (.remove keys name)
                                      keys)
                                    keys))
                                all-keys names))]
          (FastStruct. keys row-values))))))

(defn- select-validity
  ^longs [^longs validity ^Buffer indices]
  (let [n (.lsize indices)
        selected (long-array (chunk/bitmap-entry-count n) -1)]
    (dotimes [i n]
      (when-not (chunk/validity-row-valid? validity (.readLong indices i))
        (let [word (quot i 64)]
          (aset selected word (long (bit-clear (aget selected word) (rem i 64)))))))
    selected))

(defn- dataset-missing
  ^RoaringBitmap [ds]
  (let [missing (RoaringBitmap.)]
    (doseq [col (vals (dataset/columns ds))]
      (.or missing (column-missing col)))
    missing))

(defn- select-columns [ds selector]
  (let [cols (dataset/columns ds)
        selection (cond
                    (= :all selector) (map (juxt identity identity) (keys cols))
                    (map? selector) selector
                    :else (map (juxt identity identity) (distinct selector)))
        projection (apply array-map
                          (mapcat (fn [[old new]]
                                    [new (or (get cols old)
                                             (throw (RuntimeException. (str "Column not found: " old))))])
                                  selection))
        metadata (assoc (dataset/metadata ds) :derived-from :select-columns)
        names (into {} selection)
        axes (into {}
                   (keep (fn [[axis {:keys [from-col to-col] :as spec}]]
                           (when (and (contains? names from-col) (contains? names to-col))
                             [axis (assoc spec :from-col (get names from-col)
                                               :to-col (get names to-col))])))
                   (:bitemporal metadata))
        metadata (cond-> (dissoc metadata :bitemporal)
                   (seq axes) (assoc :bitemporal axes))]
    (if (seq projection)
      (with-meta (dataset/make-dataset projection {:name (dataset/ds-name ds) :metadata metadata})
        (meta ds))
      (ds-impl/construct-dataset [] (meta ds)))))

(defn- select-rows [ds rowidxs]
  (let [indices (dtype/->reader (col-impl/simplify-row-indexes (dataset/row-count ds) rowidxs))
        cols (dataset/columns ds)
        selected (apply array-map
                        (mapcat
                         (fn [[name {:keys [type data validity] :as col}]]
                           (let [view (dtype/indexed-buffer indices (raw-reader col))
                                 values (case type
                                          :float64 (dtype/->double-array view)
                                          :int64 (dtype/->long-array view)
                                          (into-array (.getComponentType (class data)) view))
                                 encoded (if validity
                                           {:type type :data values :validity (select-validity validity indices)}
                                           (column/encode-column values (select-keys col [:nullable? :no-sentinel-null?])))]
                             [name (merge (dissoc col :data :index :source :validity)
                                          encoded)]))
                         cols))]
    (with-meta (dataset/make-dataset selected
                                    {:name (dataset/ds-name ds)
                                     :metadata (assoc (dataset/metadata ds) :derived-from :select-rows)})
      (meta ds))))

;; tech.ml.dataset 8 uses ham-fisted protocol dispatch.
(let [extend-dataset (if (:method-caches ds-proto/PDataset)
                       (requiring-resolve 'ham-fisted.defprotocol/extend)
                       extend)]
  (extend-dataset
   StratumDataset
   ds-proto/PDataset
   {:is-dataset? (constantly true)
    :column (fn [ds col-name]
              (let [col-name (if (string? col-name) (keyword col-name) col-name)]
                (or (ds col-name)
                    (throw (RuntimeException. (str "Column not found: " col-name))))))
    :rows rows
    :rowvecs rowvecs}
   ds-proto/PRowCount
   {:row-count (fn ^long [ds] (long (dataset/row-count ds)))}
   ds-proto/PColumnCount
   {:column-count (fn ^long [ds] (count (dataset/columns ds)))}
   ds-proto/PMissing
   (cond-> {:missing dataset-missing}
     (contains? (:sigs ds-proto/PMissing) :num-missing)
     (assoc :num-missing (fn [ds] (.getCardinality (dataset-missing ds)))
            :any-missing? (fn [ds] (not (.isEmpty (dataset-missing ds))))))
   ds-proto/PSelectColumns
   {:select-columns select-columns}
   ds-proto/PSelectRows
   {:select-rows select-rows}))
