import Lean

open Lean

abbrev Key := Nat × Nat × Nat
abbrev Rows := HashMap Key Json

def checked (v : Except String α) : IO α := IO.ofExcept v

def readJson (p : String) : IO Json := do checked (Json.parse (← IO.FS.readFile p))

def measured (root : String) (report : Json) : IO Rows := do
  let header ← checked (report.getObjVal? "header")
  let files ← checked (header.getObjValAs? (List String) "raw")
  let mut rows : Rows := {}
  for file in files do
    let lines := (← IO.FS.readFile (System.FilePath.join root file)).splitOn "\n"
    for line in lines do
      if line.isEmpty then continue
      let j ← checked (Json.parse line)
      let run ← checked (j.getObjValAs? Nat "run")
      if run == 0 then continue
      let key : Key := (run, ← checked (j.getObjValAs? Nat "session"), ← checked (j.getObjValAs? Nat "step"))
      if rows.contains key then throw (IO.userError s!"duplicate step {key}")
      rows := rows.insert key j
  return rows

structure Counts where
  pairs : Nat := 0
  ok : Nat := 0
  ids : Nat := 0
  texts : Nat := 0
  sameText : Nat := 0
  hits : Nat := 0
  partials : Nat := 0
  misses : Nat := 0
  offErrors : Nat := 0
  cacheErrors : Nat := 0

def observe (c : Counts) (a b : Json) : Except String Counts := do
  let ka ← a.getObjValAs? String "kind"
  let kb ← b.getObjValAs? String "kind"
  unless ka == kb do throw "step kinds differ"
  let ae ← a.getObjValAs? (Option String) "error"
  let be ← b.getObjValAs? (Option String) "error"
  let mut c := { c with offErrors := c.offErrors + ae.toList.length, cacheErrors := c.cacheErrors + be.toList.length }
  if ka == "remember" then return c
  unless ka == "recall" do throw "unknown step kind"
  c := { c with pairs := c.pairs + 1 }
  if be.isNone then
    match ← b.getObjValAs? String "cache" with
    | "hit" => c := { c with hits := c.hits + 1 }
    | "partial" => c := { c with partials := c.partials + 1 }
    | "miss" => c := { c with misses := c.misses + 1 }
    | s => throw s!"unknown cache outcome {s}"
  if ae.isSome || be.isSome then return c
  let idA ← a.getObjValAs? String "digest"
  let idB ← b.getObjValAs? String "digest"
  c := { c with ok := c.ok + 1, ids := c.ids + (if idA == idB then 1 else 0) }
  match (a.getObjValAs? String "content_digest").toOption, (b.getObjValAs? String "content_digest").toOption with
  | some x, some y => return { c with texts := c.texts + 1, sameText := c.sameText + (if x == y then 1 else 0) }
  | _, _ => return c

def verify (c : Counts) (j : Json) : Except String Unit := do
  if c.partials > 0 || (j.getObjVal? "cache_partials").isOk then
    unless (← j.getObjValAs? Nat "cache_partials") == c.partials do throw "wrong partial count"
  for (k, expected) in [("recall_pairs", c.pairs), ("successful_pairs", c.ok),
    ("ordered_id_matches", c.ids), ("comparable_text_pairs", c.texts), ("ordered_text_matches", c.sameText),
    ("cache_hits", c.hits), ("cache_misses", c.misses), ("off_errors", c.offErrors), ("cache_errors", c.cacheErrors)] do
    let got ← j.getObjValAs? Nat k
    unless got == expected do throw s!"{k}: report {got}, Lean {expected}"

def headline (report : Json) : Except String (Nat × Bool) := do
  let h ← report.getObjVal? "header"
  let runs ← report.getObjValAs? (Array Json) "runs"
  let waits ← runs.mapM fun r => do (← r.getObjVal? "memory_wait_us").getObjValAs? Nat "p50"
  let some mid := (waits.qsort (· < ·))[(waits.size - 1) / 2]? | throw "no runs"
  let warmup ← report.getObjVal? "warmup"
  let mut valid := runs.size ≥ 3 && warmup != Json.null &&
    (← h.getObjValAs? Nat "time_scale_permille") == 1000 &&
    (← h.getObjValAs? (List String) "not_for_publication").isEmpty
  if valid then
    for run in runs.push warmup do
      if (← run.getObjValAs? Nat "errors") != 0 then valid := false
  return (mid, valid)

/-- The T28 rule for a locality profile, as (goal, holds). -/
def goal (profile : String) (a b : Nat) : Option (String × Bool) :=
  match profile with
  | "uniform" => some ("no_worse", 10*b ≤ 11*a)
  | "low" | "medium" | "high" => some ("halve", 2*b ≤ a)
  | _ => none

def checkTarget (direct cached comparison : Json) : Except String Unit := do
  let h ← cached.getObjVal? "header"
  if (← h.getObjValAs? String "mode") != "prefetch" then return
  let (a, okA) ← headline direct
  let (b, okB) ← headline cached
  let t ← comparison.getObjVal? "t28"
  let eligible := okA && okB && a > 0
  let expected := if eligible then Json.bool (2*b ≤ a) else Json.null
  unless (← t.getObjValAs? Nat "off_median_p50_us") == a &&
         (← t.getObjValAs? Nat "prefetch_median_p50_us") == b &&
         (← t.getObjVal? "halved") == expected do throw "incorrect T28 target"
  -- Comparisons archived before the per-profile targets carry neither field.
  if (t.getObjVal? "goal").isOk || (t.getObjVal? "met").isOk then
    let profile ← (← h.getObjVal? "profile").getObjValAs? String "name"
    let (name, met) := match goal profile a b with
      | some (g, holds) => (Json.str g, if eligible then Json.bool holds else Json.null)
      | none => (Json.null, Json.null)
    unless (← t.getObjVal? "goal") == name && (← t.getObjVal? "met") == met do
      throw "incorrect T28 profile target"

def main (args : List String) : IO Unit := do
  let [offRoot, off, cacheRoot, cache, path] := args
    | throw (IO.userError "Usage: lean --run CacheComparison.lean OFF_ROOT OFF.json CACHE_ROOT CACHE.json COMPARISON.json")
  let directReport ← readJson off
  let cacheReport ← readJson cache
  let a ← measured offRoot directReport
  let b ← measured cacheRoot cacheReport
  let directRuns ← checked (directReport.getObjValAs? (Array Json) "runs")
  let cacheRuns ← checked (cacheReport.getObjValAs? (Array Json) "runs")
  unless a.size == b.size do throw (IO.userError "different step counts")
  let mut counts : HashMap Nat Counts := {}
  for (key, direct) in a.toList do
    let some cached := b.find? key | throw (IO.userError s!"missing step {key}")
    counts := counts.insert key.1 (← checked (observe ((counts.find? key.1).getD {}) direct cached))
  let comparison ← readJson path
  checked (checkTarget directReport cacheReport comparison)
  let runs ← checked (comparison.getObjValAs? (List Json) "runs")
  for summary in runs do
    let n ← checked (summary.getObjValAs? Nat "run")
    let some c := counts.find? n | throw (IO.userError s!"unexpected run {n}")
    checked (verify c summary)
    for (source, field) in [(directRuns, "off_memory_wait_us"), (cacheRuns, "cache_memory_wait_us")] do
      let some row := source[n-1]? | throw (IO.userError s!"missing source run {n}")
      let wait ← checked (row.getObjVal? "memory_wait_us")
      unless (← checked (row.getObjValAs? Nat "run")) == n && (← checked (summary.getObjVal? field)) == wait do
        throw (IO.userError s!"wrong {field} in run {n}")
    counts := counts.erase n
  unless counts.size == 0 do throw (IO.userError "comparison omits a measured run")
  IO.println s!"Lean checked {a.size} paired steps across {runs.length} measured runs."
