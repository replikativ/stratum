(ns stratum.storage
  "Storage support for stratum snapshots and chunks.

   Provides:
   - Dataset-level commit/branch tracking via konserve
   - Index-level commit storage (no branches)
   - PSS-backed chunk persistence (nodes stored as flat UUID keys)
   - Garbage collection for unreachable PSS nodes

   Storage layout:
     [:datasets :branches]           → #{\"main\" \"feature-1\"}
     [:datasets :heads \"main\"]     → <dataset-commit-uuid>
     [:datasets :commits <uuid>]     → dataset-snapshot
     [:indices  :commits <uuid>]     → index-snapshot
     <uuid>                          → serialized PSS node (Leaf or Branch)"
  (:require [konserve.core :as k]
            [konserve.protocols :as kp]
            [hasch.core :as hasch]
            [clojure.set :as set]
            [org.replikativ.persistent-sorted-set :as pss])
  (:import [java.util UUID]))

(set! *warn-on-reflection* true)

;; ============================================================================
;; GC / Sync Coordination Lock
;; ============================================================================

(def ^:private store-locks
  "Per-store GC/sync coordination locks, keyed by the store's konserve `:id`.

   KEYED BY ID, NOT BY THE STORE OBJECT, and the distinction is the whole
   point. This used to key on the store reference and reason that
   \"file-store / S3-store records with content-based equality: two instances
   configured against the same backing storage share a lock\". They do not —
   two `connect-fs-store` calls on one path are neither `identical?` nor `=`,
   and hash differently. So two connections to one store got two independent
   monitors and a `gc!` on one could run inside a `sync!` on the other,
   sweeping chunks the other was about to reference.

   The old note that \"under-locking is impossible\" had it backwards: two
   distinct keys for ONE physical store is exactly under-locking. The safe
   direction is the opposite one, and it is the same rule
   `konserve.gc-guard` follows for the safe point — the key may be COARSER
   than the physical store (two stores collapsing onto one lock merely
   over-locks) but never FINER.

   konserve's `:id` is coarser: it is a logical identity, shared by replicas
   across machines. Within one JVM — which is all a monitor can reach — one
   id names one store.

   A store built through a backend constructor rather than
   `konserve.store/connect-store` carries no id, and falls back to the object.
   That is the old behaviour, under-locking included, so such callers should
   still avoid connecting twice.

   Stratum apps typically run with a small bounded set of stores per JVM
   (often one), so we don't worry about cleanup. Inspect the current set via
   `(locked-stores)`."
  (java.util.concurrent.ConcurrentHashMap.))

(defn- lock-key
  "What identifies the physical store for locking: its konserve `:id` when it
   has one, otherwise the store itself. See `store-locks`."
  [store]
  (or (kp/store-id store) store))

(defn- store-lock
  "Lazily allocate (or return) the Object monitor associated with
   `store`. Same store across calls → same Object. The
   `putIfAbsent` cycle resolves the racy double-allocation."
  [store]
  (let [k (lock-key store)]
    (or (.get ^java.util.concurrent.ConcurrentHashMap store-locks k)
        (let [o (Object.)
              existing (.putIfAbsent ^java.util.concurrent.ConcurrentHashMap store-locks k o)]
          (or existing o)))))

(defn with-storage-lock
  "Execute f while holding the per-store GC/sync coordination
   lock. Used by generation writes and `gc!` so that on a single store
   the two cannot interleave: `gc!`'s mark phase walks branch
   heads to determine reachability, then sweeps unreachable PSS
   nodes. If a generation write creates a fresh chunk between mark and
   sweep, the sweep would otherwise delete a node referenced by
   the just-updated branch head, corrupting the dataset.

   Different stores never block each other."
  [store f]
  (locking (store-lock store) (f)))

(defn locked-stores
  "Returns the set of stores that have an allocated coordination
   lock (i.e. have ever been passed to `with-storage-lock` in
   this JVM). For introspection / debugging — the keys are the
   actual store references."
  []
  (set (.keySet ^java.util.concurrent.ConcurrentHashMap store-locks)))

;; ============================================================================
;; Commit ID Generation
;; ============================================================================

(defn generate-commit-id
  "Generate a commit ID.
   When content-map is provided, computes a deterministic content-addressed UUID
   using hasch (for crypto-hash/merkle verification). Otherwise returns a random UUID."
  ([] (UUID/randomUUID))
  ([content-map] (hasch/uuid content-map)))

;; ============================================================================
;; Index-Level Storage (No Branches)
;; ============================================================================

(def ^:dynamic *skip-commit-write?*
  "When true, `write-index-commit!` is a no-op. Used by streaming ingest
   paths (`index-parquet!`) where intermediate index commits are wasted I/O
   — only the final commit produced by the surrounding `dataset/sync!`
   matters. Per-sync commits during a long ingest do not establish
   meaningful crash-recovery state because the chunks themselves live in
   konserve regardless."
  false)

(defn write-index-commit!
  "Write an index snapshot to [:indices :commits uuid].
   Indices do not own branches — branch management is at the dataset level.

   When `*skip-commit-write?*` is true, the write is skipped entirely."
  [store commit-id snapshot]
  (when-not *skip-commit-write?*
    ;; content-addressed commit → immutable
    (k/assoc store [:indices :commits commit-id] snapshot {:immutable? true} {:sync? true}))
  snapshot)

(defn load-index-commit
  "Load an index snapshot by commit ID from [:indices :commits uuid]."
  [store commit-id]
  (k/get store [:indices :commits commit-id] nil {:sync? true}))

;; ============================================================================
;; Dataset-Level Storage (Branch Management)
;; ============================================================================

(defn write-dataset-commit!
  "Write a dataset snapshot to [:datasets :commits uuid].
   Immutable — once written, never changes."
  [store commit-id snapshot]
  (k/assoc store [:datasets :commits commit-id] snapshot {:immutable? true} {:sync? true})
  snapshot)

(defn update-dataset-head!
  "Update a dataset branch HEAD to point to a commit ID.
   [:datasets :heads branch] → commit-uuid"
  [store branch commit-id]
  (k/assoc store [:datasets :heads branch] commit-id {:sync? true}))

(defn load-dataset-head
  "Load the HEAD commit ID for a dataset branch.
   Returns UUID or nil if branch has no commits."
  [store branch]
  (k/get store [:datasets :heads branch] nil {:sync? true}))

(defn load-dataset-commit
  "Load a dataset snapshot by commit ID."
  [store commit-id]
  (k/get store [:datasets :commits commit-id] nil {:sync? true}))

(defn list-dataset-branches
  "List all registered dataset branches."
  [store]
  (let [branches (k/get store [:datasets :branches] nil {:sync? true})]
    ;; A dedicated private-world store fences old collectors with a
    ;; non-seqable seed UUID. No native branch can authorize its sweep.
    (when (uuid? branches)
      (throw (ex-info "Dedicated generation owner required" {:type ::managed-store})))
    branches))

(defn register-dataset-branch!
  "Register a new dataset branch in the branch set (atomic read-modify-write)."
  [store branch]
  (k/update store [:datasets :branches] #(conj (or % #{}) branch) {:sync? true}))

(defn unregister-dataset-branch!
  "Remove a dataset branch from the branch set and delete its HEAD pointer."
  [store branch]
  (k/update store [:datasets :branches] #(disj (or % #{}) branch) {:sync? true})
  (k/dissoc store [:datasets :heads branch] {:sync? true}))

;; ============================================================================
;; Garbage Collection (Dataset-Aware, PSS-backed)
;; ============================================================================

(defn collect-live-index-commits
  "Collect all index commit IDs referenced by dataset snapshots."
  [store dataset-commit-ids]
  (reduce
   (fn [live-idx-commits ds-commit-id]
     (if-let [ds-snapshot (load-dataset-commit store ds-commit-id)]
       (into live-idx-commits
             (keep (fn [[_col-name col-info]]
                     (:index-commit col-info))
                   (:columns ds-snapshot)))
       live-idx-commits))
   #{}
   dataset-commit-ids))

(defn collect-live-pss-addresses
  "Collect all PSS node addresses reachable from live index snapshots.
   Walks PSS trees via pss/walk-addresses to find all stored node UUIDs."
  [store index-commit-ids]
  (let [live-addrs (atom #{})]
    (doseq [idx-commit-id index-commit-ids]
      (when-let [snapshot (load-index-commit store idx-commit-id)]
        (when-let [pss-root (:pss-root snapshot)]
          ;; Create a CachedStorage to restore the tree for walking
          (let [cached-storage ((requiring-resolve 'stratum.cached-storage/create-storage)
                                store {:crypto-hash? (:crypto-hash? (:metadata snapshot))})
                cmp @(requiring-resolve 'stratum.index/chunk-entry-comparator)
                tree (pss/restore-by cmp pss-root cached-storage
                                     {:measure @(requiring-resolve 'stratum.index/chunk-entry-measure-ops)
                                      :branching-factor @(requiring-resolve 'stratum.cached-storage/BRANCHING_FACTOR)
                                      :ref-type :weak})]
            ;; walk-addresses calls consume-fn with each address; return true to recurse
            (pss/walk-addresses tree (fn [addr] (swap! live-addrs conj addr) true))))))
    @live-addrs))

(defn generation-reachable-keys
  "Return the exact konserve keys needed to reopen one immutable dataset
   generation. Parent generations and mutable branch cells are deliberately
   excluded: an embedding system owns history and ref retention policy. When
   using this API, that owner must be the sole GC authority for the shared
   store; standalone `gc!` intentionally traces only Stratum-native branches."
  [store generation-id]
  (with-storage-lock
    store
    (fn []
      (when-not (load-dataset-commit store generation-id)
        (throw (ex-info "Dataset generation not found"
                        {:generation-id generation-id})))
      (let [index-ids (collect-live-index-commits store #{generation-id})
            pss-addresses (collect-live-pss-addresses store index-ids)]
        (into #{[:datasets :commits generation-id]}
              (concat (map (fn [index-id]
                             [:indices :commits index-id])
                           index-ids)
                      pss-addresses))))))

(defn- list-all-keys-by-prefix
  "List all keys with a given 2-element vector prefix."
  [store prefix-1 prefix-2]
  (let [all-key-infos (k/keys store {:sync? true})
        all-keys (map :key all-key-infos)]
    (->> all-keys
         (filter #(and (vector? %)
                       (= 3 (count %))
                       (= prefix-1 (first %))
                       (= prefix-2 (second %))))
         (map #(nth % 2))
         set)))

(defn- list-all-flat-uuid-keys
  "List all flat UUID keys in konserve (PSS node addresses)."
  [store]
  (let [all-key-infos (k/keys store {:sync? true})
        all-keys (map :key all-key-infos)]
    (->> all-keys
         (filter #(instance? UUID %))
         set)))

(defn gc!
  "Mark-and-sweep GC from dataset branch heads.

   1. Mark: Load all branches from [:datasets :branches]
   2. For each branch: load HEAD commit, walk parent chain
   3. Collect reachable dataset commits → index commits → PSS node addresses
   4. Sweep: Delete unreachable PSS nodes, index commits, dataset commits

   Returns: map with :deleted-pss-nodes, :deleted-index-commits, :deleted-dataset-commits counts."
  [store]
  (with-storage-lock store
    (fn []
      (let [;; 1. Find all branches and their HEAD commits
            branches (or (list-dataset-branches store) #{})

        ;; 2. Walk parent chains to find all reachable dataset commits
            reachable-ds-commits
            (loop [queue (vec (keep #(load-dataset-head store %) branches))
                   visited #{}]
              (if (empty? queue)
                visited
                (let [[current & rest] queue]
                  (if (or (nil? current) (visited current))
                    (recur (vec rest) visited)
                    (let [snapshot (load-dataset-commit store current)
                          parents (when snapshot (seq (:parents snapshot)))]
                      (recur (into (vec rest) parents)
                             (conj visited current)))))))

        ;; 3. Collect reachable index commits from dataset snapshots
            reachable-idx-commits (collect-live-index-commits store reachable-ds-commits)

        ;; 4. Collect reachable PSS node addresses from index snapshots
            reachable-pss-addrs (collect-live-pss-addresses store reachable-idx-commits)

        ;; 5. List ALL stored keys
            all-pss-addrs (list-all-flat-uuid-keys store)
            all-idx-commits (list-all-keys-by-prefix store :indices :commits)
            all-ds-commits (list-all-keys-by-prefix store :datasets :commits)

        ;; 6. Compute dead sets
            dead-pss-addrs (set/difference all-pss-addrs reachable-pss-addrs)
            dead-idx-commits (set/difference all-idx-commits reachable-idx-commits)
            dead-ds-commits (set/difference all-ds-commits reachable-ds-commits)]

    ;; 7. Sweep
        (doseq [addr dead-pss-addrs]
          (k/dissoc store addr {:sync? true}))
        (doseq [idx-uuid dead-idx-commits]
          (k/dissoc store [:indices :commits idx-uuid] {:sync? true}))
        (doseq [ds-uuid dead-ds-commits]
          (k/dissoc store [:datasets :commits ds-uuid] {:sync? true}))

        {:deleted-pss-nodes (count dead-pss-addrs)
         :deleted-index-commits (count dead-idx-commits)
         :deleted-dataset-commits (count dead-ds-commits)
         :kept-pss-nodes (count reachable-pss-addrs)
         :kept-index-commits (count reachable-idx-commits)
         :kept-dataset-commits (count reachable-ds-commits)}))))

;; ============================================================================
;; Temporal Lookups
;; ============================================================================

(defn find-commit-by-metadata
  "Walk commit history from branch HEAD, return first commit-id whose
   metadata satisfies pred-fn. Used for Datahike tx lookup.

   Walks from HEAD backwards through parent chain. Returns the commit UUID
   of the first commit where (pred-fn (:metadata snapshot)) is truthy,
   or nil if no match is found.

   Options:
     :limit - maximum commits to walk (default 1000)"
  ([store branch pred-fn]
   (find-commit-by-metadata store branch pred-fn {}))
  ([store branch pred-fn {:keys [limit] :or {limit 1000}}]
   (let [head-id (load-dataset-head store branch)]
     (when head-id
       (loop [queue [head-id]
              visited #{}
              n 0]
         (when (and (seq queue) (< n limit))
           (let [[current & rest] queue]
             (if (or (nil? current) (visited current))
               (recur (vec rest) visited (inc n))
               (let [snapshot (load-dataset-commit store current)]
                 (if (and snapshot (pred-fn (:metadata snapshot)))
                   current
                   (recur (into (vec rest) (when snapshot (seq (:parents snapshot))))
                          (conj visited current)
                          (inc n))))))))))))

(comment
  ;; Example usage
  (require '[konserve.memory :refer [new-mem-store]])
  (require '[stratum.index :as index])

  ;; Create store
  (def store (new-mem-store (atom {}) {:sync? true}))

  ;; Create and commit an index (no branch — indices don't own branches)
  (def idx (-> (index/make-index :float64)
               index/idx-transient
               (index/idx-append! 1.0)
               (index/idx-append! 2.0)
               index/idx-persistent!))
  (def synced (index/idx-sync! idx store))

  ;; GC from dataset branch heads
  (gc! store))
