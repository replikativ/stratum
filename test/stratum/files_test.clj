(ns stratum.files-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [konserve.store :as kstore]
            [stratum.dataset :as dataset]
            [stratum.files :as files]
            [stratum.index :as index]))

(defn- write-csv! [file rows]
  (spit file (str/join "\n" (cons "id,price" (map (fn [i] (str i "," (* 0.5 i))) (range rows))))))

(defn- totals [ds]
  [(dataset/row-count ds) (index/idx-sum (:index (dataset/column ds :price)))])

(deftest a-file-indexed-before-cbor-is-read-and-indexed-again
  (let [dir (.toFile (java.nio.file.Files/createTempDirectory
                      "stratum-files-" (make-array java.nio.file.attribute.FileAttribute 0)))
        csv (io/file dir "orders.csv")
        path (.getAbsolutePath csv)
        data-dir (str dir "/data")
        store-dir (files/file-store-dir data-dir path)
        config {:backend :file :path store-dir
                :id (java.util.UUID/nameUUIDFromBytes (.getBytes ^String store-dir "UTF-8"))
                :config {:encoding {:serializer :FressianSerializer}}}]
    (try
      (write-csv! csv 20000)
      (io/make-parents (io/file store-dir))
      (let [old (kstore/create-store config {:sync? true})]
        (files/load-or-index-file! path {:store old :branch "main"})
        (kstore/release-store config old {:sync? true}))
      ;; A store that cannot be read is indexed again, so the file must no
      ;; longer say what the store does.
      (let [indexed (.lastModified csv)]
        (write-csv! csv 30000)
        (.setLastModified csv indexed)
        (is (= [20000 99995000.0] (totals (files/load-or-index-file! path data-dir))))
        (.setLastModified csv (+ 5000 indexed)))
      (is (= [30000 224992500.0] (totals (files/load-or-index-file! path data-dir))))
      (let [indexed (.lastModified csv)]
        (write-csv! csv 10)
        (.setLastModified csv indexed)
        (is (= [30000 224992500.0] (totals (files/load-or-index-file! path data-dir)))))
      (let [store (#'files/open-file-store store-dir)]
        (is (= :BoringSerializer (:default-serializer store)))
        (kstore/release-store config store {:sync? true}))
      (finally
        (run! #(.delete ^java.io.File %) (reverse (file-seq dir)))))))
