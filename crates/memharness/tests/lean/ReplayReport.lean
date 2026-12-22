import Lean

open Lean

structure Totals where
  wait : Nat := 0
  recallWait : Nat := 0
  tokens : Nat := 0
  calls : Nat := 0
  errors : Nat := 0

structure Steps where
  tasks : HashMap Nat Totals := {}
  recalls : Array Nat := #[]
  remembers : Array Nat := #[]
  hits : Nat := 0
  partials : Nat := 0
  misses : Nat := 0

def addStep (run : Nat) (result : Steps) (raw : Json) : Except String Steps := do
  let n ← raw.getObjValAs? Nat "run"
  unless n == run do throw s!"Expected run {run}, got {n}"
  let session ← raw.getObjValAs? Nat "session"
  let time ← raw.getObjValAs? Nat "latency_us"
  let tokens ← raw.getObjValAs? Nat "tokens"
  let calls ← raw.getObjValAs? Nat "calls"
  let error ← raw.getObjValAs? (Option String) "error"
  let kind ← raw.getObjValAs? String "kind"
  unless kind == "recall" || kind == "remember" do throw s!"Unexpected step kind {kind}"
  let old := (result.tasks.find? session).getD {}
  let next : Totals := {
    wait := old.wait + time
    tokens := old.tokens + tokens
    recallWait := old.recallWait + (if kind == "recall" then time else 0)
    calls := old.calls + calls
    errors := old.errors + (if error.isSome then 1 else 0)
  }
  let source := (raw.getObjValAs? String "cache").toOption
  pure {
    hits := result.hits + (if source == some "hit" then 1 else 0)
    partials := result.partials + (if source == some "partial" then 1 else 0)
    misses := result.misses + (if source == some "miss" then 1 else 0)
    tasks := result.tasks.insert session next
    recalls := if kind == "recall" then result.recalls.push time else result.recalls
    remembers := if kind == "remember" then result.remembers.push time else result.remembers
  }

def percentile (sorted : Array Nat) (p : Nat) : Nat :=
  let rank := (p * sorted.size + 99) / 100
  sorted[rank - 1]?.getD 0

example : percentile #[10, 20, 30, 40] 50 = 20 := by decide
example : percentile #[10, 20, 30, 40] 95 = 40 := by decide

def checkValue (summary : Json) (key : String) (expected : Nat) : Except String Unit := do
  let got ← summary.getObjValAs? Nat key
  unless got == expected do throw s!"{key}: Rust report has {got}, Lean computed {expected}"

def checkDist (summary : Json) (key : String) (values : Array Nat) : Except String Unit := do
  let actual ← summary.getObjVal? key
  let sorted := values.qsort (· < ·)
  checkValue actual "p50" (percentile sorted 50)
  checkValue actual "p95" (percentile sorted 95)
  checkValue actual "mean" (values.foldl (· + ·) 0 / values.size)

def checkLatency (summary : Json) (key : String) (values : Array Nat) : Except String Unit := do
  let actual ← summary.getObjVal? key
  let sorted := values.qsort (· < ·)
  checkValue actual "p50" (percentile sorted 50)
  checkValue actual "p95" (percentile sorted 95)
  checkValue actual "p99" (percentile sorted 99)

def checkRun (summary : Json) (raw : List String) : Except String Unit := do
  let run ← summary.getObjValAs? Nat "run"
  let result ← raw.foldlM (fun totals line => do addStep run totals (← Json.parse line)) {}
  let tasks := (result.tasks.toList.map Prod.snd).toArray
  unless !tasks.isEmpty do throw s!"No raw steps for run {run}"
  checkValue summary "tasks" tasks.size
  checkValue summary "recalls" result.recalls.size
  checkValue summary "remembers" result.remembers.size
  checkValue summary "errors" (tasks.foldl (fun n task => n + task.errors) 0)
  checkDist summary "memory_wait_us" (tasks.map (·.wait))
  checkDist summary "recall_wait_us" (tasks.map (·.recallWait))
  checkDist summary "tokens" (tasks.map (·.tokens))
  let callsKey := if (summary.getObjVal? "http_calls").isOk then "http_calls" else "backend_calls"
  if callsKey == "http_calls" then
    let cache ← summary.getObjVal? "cache_recalls"
    checkValue cache "hits" result.hits
    if result.partials > 0 || (cache.getObjVal? "partials").isOk then
      checkValue cache "partials" result.partials
    checkValue cache "misses" result.misses
  checkDist summary callsKey (tasks.map (·.calls))
  checkDist summary "errors_per_task" (tasks.map (·.errors))
  checkLatency summary "recall_latency_us" result.recalls
  checkLatency summary "remember_latency_us" result.remembers

def checked (result : Except String α) : IO α :=
  match result with
  | .ok value => pure value
  | .error e => throw (IO.userError e)

def metric (text name : String) : Except String Nat := do
  let rows := (text.splitOn "\n").filter (·.startsWith ("baid_prefetch_" ++ name ++ " "))
  let [row] := rows | throw s!"missing or duplicate {name}"
  let [_, n] := row.splitOn " " | throw s!"invalid {name}"
  let some value := n.toNat? | throw s!"invalid value for {name}"
  return value

def checkPrefetch (summary : Json) (text : String) : Except String Unit := do
  let counters ← summary.getObjVal? "prefetch"
  unless (← metric text "in_flight") == 0 do throw "unfinished prefetch"
  for k in ["starts", "fills", "used", "wasted", "pending"] do
    checkValue counters k (← metric text (if k == "pending" then k else k ++ "_total"))
  let fills ← metric text "fills_total"
  let used ← metric text "used_total"
  let wasted ← metric text "wasted_total"
  let pending ← metric text "pending"
  unless fills == used + wasted + pending && fills ≤ (← metric text "starts_total") do
    throw "inconsistent prefetch accounting"

def main (args : List String) : IO Unit := do
  let [root, path] := args
    | throw (IO.userError "Usage: lean --run ReplayReport.lean ROOT REPORT.json")
  let report ← checked (Json.parse (← IO.FS.readFile path))
  let header ← checked (report.getObjVal? "header")
  let mode ← checked (header.getObjValAs? String "mode")
  let files ← checked (header.getObjValAs? (List String) "raw")
  let warmup ← checked (report.getObjVal? "warmup")
  let runs ← checked (report.getObjValAs? (List Json) "runs")
  let summaries := if warmup == Json.null then runs else warmup :: runs
  unless summaries.length == files.length do throw (IO.userError "Unexpected raw file count")
  for (summary, file) in summaries.zip files do
    let contents ← IO.FS.readFile (System.FilePath.join root file)
    if mode == "prefetch" then
      let _ ← checked (summary.getObjVal? "http_calls")
      let scrape := (System.FilePath.join root file).withExtension "prom"
      checked (checkPrefetch summary (← IO.FS.readFile scrape))
    checked (checkRun summary ((contents.splitOn "\n").filter (· != "")))
  IO.println s!"Lean checked {summaries.length} run(s) in {path}"
