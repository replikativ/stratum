(ns stratum.private-worlds-model
  "Executable reference model for a fixed seed, private name reservations,
   installation and release. Recomputes the closure from scratch. The
   implementation uses incremental incoming reference counts instead.")

(defn initial [a]
  {:seed a :roots {} :parents {a nil} :values {a 0}})

(defn lineage [{:keys [parents]} id]
  (set (take-while some? (iterate parents id))))

(defn live [{:keys [roots seed] :as m}]
  (into #{seed} (mapcat #(lineage m %)) (vals roots)))

(defn step [{:keys [roots] :as m} [op slot id value]]
  (case op
    :reserve (do (assert (not (contains? roots slot)))
                 (assert (contains? (live m) id))
                 (assoc-in m [:roots slot] id))
    :install (let [base (get roots slot)]
               (assert base)
               (assert (not (contains? (:values m) id)))
               (-> m (assoc-in [:parents id] base)
                   (assoc-in [:values id] value)
                   (assoc-in [:roots slot] id)))
    :release (update m :roots dissoc slot)))
