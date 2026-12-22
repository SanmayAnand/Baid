import Lean

open Lean

-- Compare the actual per-call charge with the request that produced it.
-- A task-level token total alone cannot detect swapping two charges.
abbrev Key := Nat × Nat
abbrev Limits := HashMap Key (Option Nat)

def key (j : Json) : Except String Key := do
  return (← j.getObjValAs? Nat "session", ← j.getObjValAs? Nat "step")

def limits (s : String) : Except String Limits := do
  let mut result : Limits := {}
  for line in s.splitOn "\n" do
    if line.isEmpty then continue
    let j ← Json.parse line
    let k ← key j
    if result.contains k then throw s!"duplicate trace step {k}"
    match ← j.getObjValAs? String "kind" with
    | "recall" => result := result.insert k (some (← j.getObjValAs? Nat "budget"))
    | "remember" => result := result.insert k none
    | other => throw s!"unknown kind {other}"
  if result.size == 0 then throw "empty trace"
  return result

def check (run : Nat) (expected : Limits) (s : String) : Except String Nat := do
  let mut pending := expected
  let mut count := 0
  for line in s.splitOn "\n" do
    if line.isEmpty then continue
    let j ← Json.parse line
    let k ← key j
    let some limit := pending.find? k | throw s!"unknown or repeated step {k}"
    unless (← j.getObjValAs? Nat "run") == run do throw s!"wrong run at {k}"
    unless (← j.getObjVal? "error") == Json.null do throw s!"failed step {k}"
    let tokens ← j.getObjValAs? Nat "tokens"
    match limit, ← j.getObjValAs? String "kind" with
    | some cap, "recall" =>
      if tokens > cap then throw s!"run {run}, step {k}: {tokens} tokens exceed {cap}"
      count := count + 1
    | none, "remember" => unless tokens == 0 do throw s!"tokens on write {k}"
    | _, _ => throw s!"step kind changed at {k}"
    pending := pending.erase k
  unless pending.size == 0 do throw s!"{pending.size} missing steps"
  return count

-- The two charges have the same task total even when swapped.
private def regression : Except String Unit := do
  let requests ← limits (String.intercalate "\n" [
    r#"{"session":1,"step":0,"kind":"recall","budget":64}"#,
    r#"{"session":1,"step":1,"kind":"recall","budget":65}"#])
  let row := fun (step tokens : Nat) => (Json.mkObj [
    ("session", toJson 1), ("step", toJson step), ("kind", toJson "recall"),
    ("tokens", toJson tokens), ("run", toJson 1), ("error", Json.null)]).compress
  let valid := row 1 65 ++ "\n" ++ row 0 64
  unless (← check 1 requests valid) == 2 do throw "wrong recall count"
  for bad in [row 0 65 ++ "\n" ++ row 1 64, row 0 64, valid ++ "\n" ++ row 0 64] do
    if let .ok _ := check 1 requests bad then throw "accepted invalid replay"

def main (args : List String) : IO Unit := do
  if args == ["self-test"] then
    IO.ofExcept regression
    IO.println "Lean rejected swapped charges, missing steps and duplicate steps."
    return
  let [root, trace, report] := args | throw (IO.userError "expected ROOT TRACE.jsonl REPORT.json")
  let requests ← IO.ofExcept (limits (← IO.FS.readFile trace))
  let j ← IO.ofExcept (Json.parse (← IO.FS.readFile report))
  let h ← IO.ofExcept (j.getObjVal? "header")
  let files ← IO.ofExcept (h.getObjValAs? (List String) "raw")
  let mode ← IO.ofExcept (h.getObjValAs? String "mode")
  let warm ← IO.ofExcept (h.getObjValAs? Bool "warmup")
  let n ← IO.ofExcept (h.getObjValAs? Nat "runs")
  unless mode == "cache-only" && warm && n ≥ 3 && files.length == n + 1 do
    throw (IO.userError "expected warm-up and measured cache-only runs")
  let mut measured := 0
  for file in files, i in [:files.length] do
    let raw ← IO.FS.readFile (System.FilePath.join root file)
    let calls ← IO.ofExcept (check i requests raw)
    if i > 0 then measured := measured + calls
  IO.println s!"Lean checked {measured} measured recall budgets and the discarded warm-up."
