import Lean

-- Original entry, TTL 60 seconds. A grace read adds five seconds, but
-- cannot relax the write log, slot identity or tenant checks.
def lookupResult (valid : Bool) (age grace : Nat) : String :=
  if valid && decide (age < 60 + grace) then "old" else "miss"

theorem invalidated (age grace : Nat) : lookupResult false age grace = "miss" := by
  simp [lookupResult]

theorem expired (age grace : Nat) (h : 60 + grace ≤ age) :
    lookupResult true age grace = "miss" := by
  simp [lookupResult, Nat.not_lt.mpr h]

def expected : List String := Id.run do
  let mut rows := []
  for op in List.range 12 do
    for age in [59, 60, 64, 65] do
      -- No change, another tenant's write, or an unrelated entity.
      let valid := [0, 3, 8].contains op
      let answer := fun grace => if op == 9 then "new" else lookupResult valid age grace
      -- A successful promotion makes the second read a RAM hit.
      let hits := if answer 5 == "old" then 1 else 0
      rows := s!"NVME {op} {age} {answer 0} {answer 5} {hits}" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "expected Rust test log")
  let rows := ((← IO.FS.readFile path).splitOn "\n").filter (·.startsWith "NVME ")
  unless rows == expected do
    throw (IO.userError s!"unexpected NVMe result or row count ({rows.length} rows)")
  IO.println s!"Lean verified {rows.length} NVMe scenarios."
