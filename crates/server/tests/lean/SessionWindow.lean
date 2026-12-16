import Lean

-- A response-to-request interval has weight 1/4 after the first sample.
def smooth (old gap : Nat) : Nat := (3 * old + gap) / 4

theorem stays_between (old gap : Nat) :
    min old gap ≤ smooth old gap ∧ smooth old gap ≤ max old gap := by
  unfold smooth
  omega

-- Independently replay the paused-clock schedule. Backend delay contributes
-- nothing, including the two seconds spent waiting for the second response.
def expected : List String := Id.run do
  let mut rows := []
  let mut mean := 0
  for i in List.range 24 do
    let gap := ((i * 137) % 901) * 1000000
    mean := if i ≤ 1 then gap else smooth mean gap
    let ns := if i == 0 then "-" else toString mean
    let outcome := if i < 2 then "Miss" else "Hit"
    rows := s!"WINDOW {i} {min (i + 1) 16} {ns} {outcome}" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw <| IO.userError "expected the Rust session trace"
  let log ← IO.FS.readFile path
  let actual := (log.splitOn "\n").filter (·.startsWith "WINDOW ")
  unless actual == expected do
    throw <| IO.userError s!"session trace differs: expected {expected.length} rows, got {actual.length}, first missing {expected.find? (!actual.contains ·)}"
  IO.println s!"Lean verified {actual.length} Rust session snapshots."
