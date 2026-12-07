(ns wide-read-bench
  "Quanta-shaped read benchmark. Run with clojure -M:wide-read [rows-per-asset] [runs] [legacy]."
  (:require [clojure.pprint :refer [print-table]]
            [clojure.string :as str]
            [stratum.api :as st]
            [stratum.dataset :as dataset]
            [stratum.query.columns :as columns]
            [stratum.query.postprocess :as post]
            [stratum.query.projection :as projection]
            [stratum.sql :as sql])
  (:import [com.sun.management ThreadMXBean]
           [java.lang.management ManagementFactory]
           [java.sql Connection DriverManager ResultSet]))

(set! *warn-on-reflection* true)

(def ^:private asset-count 50)
(def ^:private asset-names (mapv #(str "ASSET-" %) (range asset-count)))
(def ^:private selected-columns [:asset :date :open :high :low :close :volume :ticks])
(def ^:private projection "SELECT asset, date, open, high, low, close, volume, ticks FROM bars")
(def ^:private ^ThreadMXBean thread-bean (ManagementFactory/getThreadMXBean))

(defn make-table
  "Build the same asset-major daily bars generated in DuckDB."
  [rows-per-asset]
  (let [n (* asset-count rows-per-asset)]
    (st/ensure-indexed
     (st/make-dataset
      {:asset (into-array String (mapcat #(repeat rows-per-asset %) asset-names))
       :date (long-array (map #(mod % rows-per-asset) (range n)))
       :open (double-array (range n))
       :high (double-array (map inc (range n)))
       :low (double-array (map dec (range n)))
       :close (double-array (range n))
       :volume (double-array (range n))
       :ticks (long-array (map #(mod % 7) (range n)))}))))

(defn query-sql
  [lo hi]
  (str projection
       " WHERE asset IN (" (str/join ", " (map #(str "'" % "'") asset-names)) ")"
       " AND date >= " lo " AND date <= " hi))

(defn- create-duck-table!
  [^Connection connection rows-per-asset]
  (with-open [statement (.createStatement connection)]
    (.execute statement "SET threads = 1")
    (.execute statement
              (str "CREATE TABLE bars AS SELECT 'ASSET-' || (i // " rows-per-asset
                   ")::VARCHAR AS asset, i % " rows-per-asset " AS date,"
                   " i::DOUBLE AS open, (i + 1)::DOUBLE AS high, (i - 1)::DOUBLE AS low,"
                   " i::DOUBLE AS close, i::DOUBLE AS volume, i % 7 AS ticks"
                   " FROM range(" (* asset-count rows-per-asset) ") t(i)"))))

(defn- jdbc-rows
  [^ResultSet result]
  (loop [rows (transient [])]
    (if (.next result)
      (recur (conj! rows {:asset (.getString result (int 1))
                          :date (.getLong result (int 2))
                          :open (.getDouble result (int 3))
                          :high (.getDouble result (int 4))
                          :low (.getDouble result (int 5))
                          :close (.getDouble result (int 6))
                          :volume (.getDouble result (int 7))
                          :ticks (.getLong result (int 8))}))
      (persistent! rows))))

(defn- jdbc-measure
  [^Connection connection ^String statement fetch?]
  (with-open [stmt (.createStatement connection)
              result (.executeQuery stmt statement)]
    (if fetch?
      (let [fetch-start (System/nanoTime)
            rows (jdbc-rows result)]
        {:rows rows :fetch-ms (/ (- (System/nanoTime) fetch-start) 1e6)})
      {})))

(defn- median [xs]
  (let [ordered (vec (sort xs))]
    (nth ordered (quot (count ordered) 2))))

(defn- summarize
  [label runs f]
  (dotimes [_ 3] (f))
  (let [samples (mapv (fn [_]
                        (let [allocated (.getCurrentThreadAllocatedBytes thread-bean)
                              start (System/nanoTime)
                              stages (f)
                              elapsed (/ (- (System/nanoTime) start) 1e6)
                              heap-mib (/ (- (.getCurrentThreadAllocatedBytes thread-bean) allocated)
                                          1048576.0)]
                          (assoc (dissoc stages :rows) :ms elapsed :heap-mib heap-mib)))
                      (range runs))]
    (into {:path label}
          (map (fn [k] [k (double (median (map k samples)))]))
          (keys (first samples)))))

(defn- measure-stratum
  [f]
  (let [materialize columns/materialize-columns
        sort-rows post/apply-order
        sort-positions projection/order-permutation
        timings (volatile! {:materialize-ms 0.0 :sort-ms 0.0})
        timed (fn [k f args]
                (let [start (System/nanoTime)
                      value (apply f args)]
                  (vswap! timings update k + (/ (- (System/nanoTime) start) 1e6))
                  value))]
    (with-redefs [columns/materialize-columns (fn [& args] (timed :materialize-ms materialize args))
                  post/apply-order (fn [& args] (timed :sort-ms sort-rows args))
                  projection/order-permutation (fn [& args] (timed :sort-ms sort-positions args))]
      (f)
      @timings)))

(defn- check-results!
  [row-results jdbc-results projected table]
  (when-not (= row-results jdbc-results)
    (throw (ex-info "Ordered rows differ between engines" {})))
  (let [dictionary (:dict (dataset/column table :asset))
        projected-rows (mapv (fn [i]
                               (into {}
                                     (map (fn [k]
                                            (let [v (java.lang.reflect.Array/get (get projected k) (int i))]
                                              [k (if (= k :asset) (nth dictionary v) v)])))
                                     selected-columns))
                             (range (:n-rows projected)))]
    (when-not (= row-results (sort-by (juxt :asset :date) projected-rows))
      (throw (ex-info "Stratum columnar projection differs from ordered rows" {})))))

(defn- bench-window
  [^Connection connection table lo hi runs]
  (let [query (query-sql lo hi)
        ordered (str query " ORDER BY asset, date")
        dates-only (str projection " WHERE date >= " lo " AND date <= " hi " ORDER BY asset, date")
        count-sql (str "SELECT count(*) FROM bars" (subs query (.indexOf ^String query " WHERE")))
        registry {"bars" table}
        columnar (assoc (:query (sql/parse-sql query {"bars" (dataset/columns table)})) :result :columns)
        rows (st/q ordered registry)]
    (check-results! rows (:rows (jdbc-measure connection ordered true)) (st/q columnar) table)
    (when-not (= rows (st/q dates-only registry))
      (throw (ex-info "Removing the all-assets predicate changes the benchmark result" {})))
    (println "\nWindow" lo "to" hi "—" (count rows) "rows matched")
    (print-table [:path :ms :heap-mib :materialize-ms :sort-ms :fetch-ms]
                 [(summarize :stratum-ordered-rows runs #(measure-stratum (fn [] (st/q ordered registry))))
                  (summarize :stratum-unordered-rows runs #(measure-stratum (fn [] (st/q query registry))))
                  (summarize :stratum-ordered-without-in runs #(measure-stratum (fn [] (st/q dates-only registry))))
                  (summarize :stratum-unordered-columns runs #(measure-stratum (fn [] (st/q columnar))))
                  (summarize :stratum-count runs #(measure-stratum (fn [] (st/q count-sql registry))))
                  (summarize :duckdb-ordered-execute runs #(jdbc-measure connection ordered false))
                  (summarize :duckdb-ordered-rows runs #(jdbc-measure connection ordered true))
                  (summarize :duckdb-count runs #(jdbc-measure connection count-sql false))])
    (println "Stratum plan:\n" (:plan-tree (st/explain ordered registry {:analyze? true})))
    (with-open [statement (.createStatement connection)
                result (.executeQuery statement (str "EXPLAIN ANALYZE " ordered))]
      (when (.next result) (println "DuckDB plan:\n" (.getString result (int 2)))))))

(defn -main [& [rows-per-asset runs mode]]
  (let [dates (parse-long (or rows-per-asset "5260"))
        runs (parse-long (or runs "9"))]
    (when-not (and (pos-int? dates) (pos-int? runs))
      (throw (IllegalArgumentException. "Supply positive rows-per-asset and run counts.")))
    (when-not (contains? #{nil "legacy"} mode)
      (throw (IllegalArgumentException. "The optional comparison mode is legacy.")))
    (binding [projection/*enabled* (nil? mode)]
      (let [table (make-table dates)
            middle (quot dates 2)]
        (Class/forName "org.duckdb.DuckDBDriver")
        (with-open [connection (DriverManager/getConnection "jdbc:duckdb:")]
          (create-duck-table! connection dates)
          (println "DuckDB" (.getDatabaseProductVersion (.getMetaData connection))
                   "at one thread;" (dataset/row-count table) "indexed rows")
          (println "Stratum projection:" (if projection/*enabled* "selection enabled" "legacy"))
          (bench-window connection table 0 (dec dates) runs)
          (when (> dates 32)
            (bench-window connection table middle (min (dec dates) (+ middle 31)) runs)))))))
