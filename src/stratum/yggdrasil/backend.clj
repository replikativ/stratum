(ns ^:no-doc stratum.yggdrasil.backend
  "Admission, exclusion and staging recovery for a fresh local file store."
  (:require [clojure.java.io :as io]
            [konserve.core :as k]
            [konserve.filestore :as fs]
            [konserve.store :as ks])
  (:import [java.nio.channels FileChannel FileLock]
           [java.nio.file Files LinkOption OpenOption Path StandardOpenOption]
           [java.nio.file.attribute BasicFileAttributes FileAttribute]))

(defn- refuse! [why] (throw (ex-info (name why) {:type why})))

(defn- directory-id [^Path path]
  (let [attrs (Files/readAttributes path BasicFileAttributes
                                    (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))]
    (when-not (and (.isDirectory attrs) (.fileKey attrs)) (refuse! ::invalid-directory))
    (str (.fileKey attrs))))

(defn- sync-directory! [^Path path]
  (with-open [channel (FileChannel/open path (into-array OpenOption [StandardOpenOption/READ]))]
    (.force channel true)))

;; Some platforms drop a process's advisory lock when *any* channel to the
;; same file closes. Reserve the canonical name before opening the channel.
(defonce ^:private leases (atom #{}))

(defn check! [{:keys [^FileLock lease data directory]}]
  (when-not (.isValid lease) (refuse! ::closed))
  (when-not (= directory (directory-id data)) (refuse! ::replaced)))

(defn recover! [{:keys [store data directory] :as backend}]
  (check! backend)
  (sync-directory! data)
  (fs/cleanup-staging! store {:exclusive? true :directory-id directory}))

(defn close! [{:keys [store config ^FileChannel channel path]}]
  (when (.isOpen channel)
    (try
      (ks/release-store config store {:sync? true})
      (finally
        (.close channel)
        (swap! leases disj path)))))

(defn- connect! [root epoch create? lease initialize]
  (let [data (.resolve ^Path root "data")
        config {:backend :file :id epoch :path (str data)}
        _ (when-not create?
            (directory-id data)
            (when-not (ks/store-exists? config {:sync? true}) (refuse! ::missing-store)))
        store ((if create? ks/create-store ks/connect-store) config {:sync? true})]
    (try
      (let [{:keys [sync-blob? lock-blob? in-place? allow-unsafe-directory-sync?]} (:config store)]
        (when-not (and (= :machine (k/conditional-write-domain store))
                       (true? sync-blob?) (true? lock-blob?)
                       (false? in-place?) (not allow-unsafe-directory-sync?))
          (refuse! ::unsafe-storage)))
      (let [owner (initialize (assoc lease :data data :directory (directory-id data)
                                     :config config :store store))]
        (when create?
          (sync-directory! root)
          (sync-directory! (.getParent ^Path root)))
        owner)
      (catch Throwable e
        (ks/release-store config store {:sync? true})
        (throw e)))))

(defn attach! [path epoch create? initialize]
  (when-not (and (uuid? epoch) (string? path) (.isAbsolute (io/file path))
                 (not (Files/isSymbolicLink (.toPath (io/file path)))))
    (refuse! ::invalid-location))
  (let [root (.toPath (.getCanonicalFile (io/file path)))
        path (str root)
        file (.resolve root "lease")
        flags (cond-> [StandardOpenOption/WRITE LinkOption/NOFOLLOW_LINKS]
                create? (conj StandardOpenOption/CREATE_NEW))]
    (when create? (Files/createDirectory root (make-array FileAttribute 0)))
    (locking leases
      (when (contains? @leases path) (refuse! ::busy))
      (swap! leases conj path))
    (try
      (let [channel (FileChannel/open file (into-array OpenOption flags))]
        (try
          (let [lease (or (.tryLock channel) (refuse! ::busy))]
            (connect! root epoch create? {:path path :lease lease :channel channel} initialize))
          (catch Throwable e (.close channel) (throw e))))
      (catch Throwable e (swap! leases disj path) (throw e)))))
