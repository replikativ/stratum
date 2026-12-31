(ns stratum.private-worlds-recovery
  "Process interruption fixture. Run via scripts/private-worlds.sh."
  (:require [clojure.edn :as edn]
            [konserve.core :as k]
            [org.replikativ.spindel.core :as sp :refer [task]]
            [org.replikativ.spindel.stores :as stores]
            [org.replikativ.spindel.stores.store :as store]
            [org.replikativ.spindel.stores.yggdrasil :as y]
            [stratum.dataset :as ds]
            [stratum.index :as idx]
            [stratum.yggdrasil.checkpoints :as world]
            [yggdrasil.protocols :as p]))

(defn- close! [w]
  (assert (= :deleted (:status (stores/await-closed (stores/close! w) 30000)))))

(defn- native [dataset]
  (mapv #(idx/idx-get (get-in (ds/columns dataset) [% :index]) 0) [:x :y]))

(defn- update-cell! [writer column n]
  (swap! writer #(-> % transient (ds/set-at! column 0 n) persistent!))
  :ok)

(defn- write! [w column n]
  (assert (= :ok (sp/value (sp/with-world w
                             (task (stores/write :data (fn [writer] (update-cell! writer column n)))))
                           30000 ::timeout))))

(defn- cut [provider w]
  {:data {:identity (store/-identity provider)
          :version (:data (stores/versions w))}})

(defn- review [child]
  (let [result (deref (stores/retain! (stores/changes child)) 30000 ::timeout)]
    (assert (= :retained (:status result)))
    result))

(defn- save! [dir value]
  (spit (str dir "/host.edn") (pr-str value)))

(defn- author! [dir path]
  (let [epoch (random-uuid)
        seed (world/index-dataset (ds/make-dataset {:x (long-array [1]) :y (long-array [9])}))]
    (save! dir {:epoch epoch})
    (with-open [raw (world/create! path epoch :dataset seed)]
      (let [provider (y/world-store raw {:exclusive? true})
            root (sp/world)
            _ (stores/register! root :data provider)
            parent (stores/fork! root)
            _ (write! parent :x 2)
            child (stores/fork! parent)]
        (write! child :x 3)
        (review child)
        (save! dir {:epoch epoch :session stores/session
                    :begin (cut provider child) :review-basis (cut provider parent)})
        (close! child)
        (close! parent)
        (world/collect! (p/with-checkpoints raw {:exclusive? true}))
        (.halt (Runtime/getRuntime) 17)))))

(defn- restore! [dir path {:keys [epoch session begin review-basis]}]
  (with-open [raw (world/reopen! path epoch :dataset)]
    (let [s (p/with-checkpoints raw {:exclusive? true})
          provider (y/world-store raw {:exclusive? true})
          root (sp/world)
          _ (stores/register! root :data provider)
          _ (assert (= #{session} (set (keys (stores/leftovers provider)))))
          child (stores/fork! root {:begin begin :review-basis review-basis})
          {:keys [changes holder]} (review child)]
      (close! child)
      ;; The harness waited for the retiring process. Replacement holds
      ;; already cover both sides when the old session is removed.
      (stores/remove-session! provider session)
      (world/collect! s)
      (assert (= [2 9] (stores/view-change changes :data :before native)))
      (assert (= [3 9] (stores/view-change changes :data :after native)))
      (let [target (stores/fork! root {:begin review-basis})
            _ (write! target :y 10)
            result (deref (stores/prepare! changes target
                                           (fn [{:keys [writer target]}]
                                             (assert (= [2 10] (native target)))
                                             (update-cell! writer :x 3)))
                          30000 ::timeout)]
        (assert (= :retained (:status result)))
        (assert (= :landed (:status (deref (stores/land-in-fork! target (:changes result))
                                           30000 ::timeout))))
        (assert (= [3 10] (stores/view-in target :data native)))
        (close! (:holder result))
        (close! target))
      (close! holder)
      (close! root)
      (world/collect! s)
      (assert (empty? (p/root-names s)))
      ;; Crash on either side of the actual directory CAS in two attempts.
      (let [base (p/checkpoint-id s)
            save k/assoc]
        (with-redefs [k/assoc
                      (fn [store key v & options]
                        (let [id (get-in v [:roots "pending"])]
                          (when (and id (not= base id))
                            (save! dir {:epoch epoch :orphan id})
                            (.halt (Runtime/getRuntime) 18))
                          (apply save store key v options)))]
          (p/write-at! s "pending" base #(update-cell! % :x 4)))))))

(defn- retry! [dir path {:keys [epoch orphan]}]
  (with-open [raw (world/reopen! path epoch :dataset)]
    (let [s (p/with-checkpoints raw {:exclusive? true})
          base (p/checkpoint-id s)
          save k/assoc]
      (assert (= #{"pending"} (p/root-names s)))
      (assert (= ::p/version-gone
                 (try (p/retain! s "invalid" orphan)
                      (catch Exception e (:type (ex-data e))))))
      (assert (pos? (world/collect! s)))
      (p/release! s ["pending"])
      (with-redefs [k/assoc
                    (fn [store key v & options]
                      (let [id (get-in v [:roots "retry"])
                            result (apply save store key v options)]
                        (when (and id (not= base id))
                          (save! dir {:epoch epoch :installed id})
                          (.halt (Runtime/getRuntime) 19))
                        result))]
        (p/write-at! s "retry" base #(update-cell! % :x 5))))))

(defn- done! [path {:keys [epoch installed]}]
  (with-open [raw (world/reopen! path epoch :dataset)]
    (let [s (p/with-checkpoints raw {:exclusive? true})]
      (assert (= #{"retry"} (p/root-names s)))
      (assert (= [5 9] (p/with-checkpoint s installed native)))
      (p/release! s ["retry"])
      (assert (pos? (world/collect! s)))
      (assert (= [1 9] (p/with-checkpoint s (p/checkpoint-id s) native)))
      (println "Spindel review, preparation and both interruption boundaries passed."))))

(defn -main [phase dir]
  (try
    (let [path (str dir "/world")
          host (when-not (= phase "author") (edn/read-string (slurp (str dir "/host.edn"))))]
      (case phase
        "author" (author! dir path)
        "restore" (restore! dir path host)
        "retry" (retry! dir path host)
        "done" (done! path host)))
    (finally (shutdown-agents))))
