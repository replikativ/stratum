# Private Stratum worlds

A dedicated owner gives Spindel a fixed, immutable seed and isolated
descendants. Stratum's ordinary branches, collectors and Yggdrasil adapter
keep their previous behavior. This interface does not publish a branch.

Load the optional `stratum.yggdrasil.checkpoints` namespace with
Yggdrasil 0.5.79 and Konserve 0.9.431. The `:worlds` alias also pins
Spindel 0.3.244 and partial-cps 0.1.82. The ordinary Stratum library
dependencies remain unchanged.

## Admission

Use a fresh absolute directory on a host-controlled local filesystem
with working file locks, atomic replacement, durable files and directory
sync. Record that path, a fresh UUID and the kind (`:index` or `:dataset`)
in the host's recovery state before creation. Keep sole ownership through
close. Exclude other handles, directory changes, raw storage access and
native maintenance. Never reuse a path or UUID after failed enrollment.
An existing store must remain separate. Import its data explicitly into
a new persistent in-memory `:int64` or `:float64` column index or a dataset
of such indices. Preserve native dictionary encodings and use serializable
metadata. Keep `:crypto-hash?` disabled throughout.

For raw arrays pass `(world/index-dataset dataset)` as the initial value.
Call it directly on the original dataset. Native index snapshots encode
nulls as `Long/MIN_VALUE`, floating-point NaN or a null dictionary code.
This helper checks that raw validity bits agree with that convention
before building indexes. Ordinary `stratum.dataset/ensure-indexed` drops
the original bitmap, so the owner cannot check it after that conversion.
Re-encode incompatible inputs explicitly. The private format rejects
separate validity bitmaps on indexed columns, `:no-sentinel-null?` and
non-nullable column overrides. Bitemporal axes declared in dataset
metadata retain their native non-nullable semantics.

```clojure
(require '[stratum.index :as idx]
         '[stratum.yggdrasil.checkpoints :as world]
         '[yggdrasil.protocols :as p])

(with-open [owner (world/create! path epoch :index
                                 (idx/index-from-seq :int64 [10 20]))]
  (let [s (p/with-checkpoints owner {:exclusive? true})
        a (p/checkpoint-id s)
        [b result] (p/write-at! s "review" a
                                (fn [w] (swap! w idx/idx-set 1 42) :done))]
    (assert (= :done result))
    (assert (= 42 (p/with-checkpoint s b #(idx/idx-get % 1))))
    (assert (= a (p/checkpoint-id s)))
    (p/release! s ["review"])))
```

Use a unique private name recorded by the host before each attempt.
A definite `::p/root-exists` collision gives no cleanup rights. A writer
receives an atom over an exact native value. Edit synchronously and leave
a persistent value in the atom. Preserve the native base, column types,
names and shape. All columns must remain indexed and agree on row count.
Use native persistent index operations or Stratum's transient dataset
edits followed by sealing the transient. Keep all native values and raw
buffers inside the callback. Do not mutate arrays, call native storage
operations or start background work. Reads receive a native value at a
single protected UUID. Return detached application data. For a full
materialization, `p/as-of` copies the values of each column to a vector,
including encoded values and a separate dictionary for dictionary columns.

## Spindel

Register the owner once on the host. Children inherit immutable versions.
A private write in the child only changes its own version.

```clojure
(require '[org.replikativ.spindel.core :as sp :refer [task]]
         '[org.replikativ.spindel.stores :as stores]
         '[org.replikativ.spindel.stores.yggdrasil :as y])

;; Inside with-open on the index owner above
(let [root (sp/world)
      ref (y/register! root :samples owner {:exclusive? true})
      child (stores/fork! root)]
  (try
    (sp/value (sp/with-world child
                (task (stores/write ref (fn [writer]
                                          (swap! writer idx/idx-set 0 99)
                                          :ok)))))
    (assert (= 99 (stores/view-in child :samples #(idx/idx-get % 0))))
    (assert (= 10 (stores/view-in root :samples #(idx/idx-get % 0))))
    (finally
      (doseq [w [child root]]
        (assert (= :deleted (:status (stores/await-closed (stores/close! w) 30000))))))))
```

Keep the owner open until cleanup completes for every world and retained
review. A production host must record and retry incomplete cleanup.

## Storage and recovery

A cooperating owner holds an OS lease. The owner stores an incarnation,
kind, fixed seed and private name-to-version map in a single revision-guarded
Konserve directory. Seed UUIDs in both native branch registries fence old
branch registration and prevent the ordinary branch-only collector from
sweeping managed roots. Only fresh random UUID commits are admitted. Stratum's content-derived IDs can repeat with a
different parent. A dataset commit binds its entire column inventory,
schema, dictionaries and row count. Index commits point to immutable PSS
trees. A standalone index names its own lineage. Dataset ancestry follows
dataset commits, and each generation retains all its column commits and nodes.

Each write reserves its base before invoking application code, flushes
new nodes synchronously, persists snapshots, validates the result and
moves the reservation to the child in one conditional directory update.
Siblings can compute concurrently. Collection and close require exclusive
access. No callback runs under the directory monitor. A failed attempt may
leave its base, complete child or unreferenced objects. No partial child
may become reachable. Reopen with `(world/reopen! path epoch kind)`, configure
the same scope and consult `p/root-names`. Only the host can establish session
death, the intended decision and release authority. Acquire replacement holds
before releasing old ones. Spindel can restore a retained `:begin` with
its trusted `:review-basis`. Ancestry checks do not enable publication.

Call `(world/collect! s)` under this owner. Reopen and collection rebuild the
complete mark from durable roots and fail on missing commits, columns or
tree nodes. Only a complete mark permits deleting unreachable keys. A
partial deletion failure is retryable. The in-memory history index is valid
only within a lease and directory revision. It tracks direct holds and
live children, so a new descendant verifies only new immutable keys.
A dataset seal writes an index snapshot for every column. Node writes
cover dirty paths. Private directory updates scale with the number of live
names. The cache of verified immutable node addresses can include retired
objects until the next collection or cold rebuild. Lost replies,
observed unexpected mutation or collection invalidate verification. Use
`{:exclusive? true :verification :full}` for a fresh scan on each transition.
Process interruption tests do not qualify power loss or arbitrary data corruption.

## Verification

From this checkout with the Stratum JDK and Clojure CLI configured, run

```sh
clojure -T:build compile-java
clojure -M:release:test:worlds -d integration/worlds -n stratum.private-worlds-test
bash scripts/private-worlds.sh
```

The executable model recomputes the transitive closure from names and
parent links for all 24 release orders of a parent, two siblings and an
alias, for each kind. The process fixture restores a retained review,
prepares it against a moved target and halts before and after the storage
decision in separate attempts. It uses a fresh directory below `TMPDIR`.
