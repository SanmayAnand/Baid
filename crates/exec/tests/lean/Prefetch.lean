import Lean

-- Default safety margin 150 ms, minimum useful window 50 ms.
theorem enoughTime (gap lag : Nat) :
    50 ≤ gap - 150 - lag ↔ lag + 200 ≤ gap := by omega

def expected : List String := Id.run do
  let mut rows := []
  for gap in [0, 149, 150, 151, 199, 200, 201, 250, 1000] do
    for lag in [0, 1, 49, 50] do
      -- A ready result, failure, cancellation vs ready, deadline vs ready, shutdown.
      for (mode, outcome) in ["Stored", "Failed", "Cancelled", "Deadline", "Cancelled"].enum do
        let state := if lag + 200 ≤ gap then outcome else "NoWindow"
        rows := s!"TASK {gap} {lag} {mode} {state}" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw <| IO.userError "expected Rust test log"
  let log ← IO.FS.readFile path
  let rows := (log.splitOn "\n").filter (·.startsWith "TASK ")
  unless rows == expected do
    throw <| IO.userError s!"unexpected prefetch state or count: {rows.length} rows, expected {expected.length}"
  IO.println s!"Lean verified {rows.length} Rust prefetch schedules."
