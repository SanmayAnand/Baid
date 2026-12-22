import Lean

/- Model the tenant budgets in bytes. Zero means the second tenant is
   absent. The server's limit is fixed for the lifetime of the process,
   even when the edited file would allow more RAM after a restart. -/
abbrev Allocation := Nat × Nat

def total (a : Allocation) := a.1 + a.2

def reload (limit : Nat) (live proposed : Allocation) : Bool × Allocation :=
  if total proposed ≤ limit then (true, proposed) else (false, live)

theorem stays_within_budget (limit : Nat) (live proposed : Allocation)
    (valid : total live ≤ limit) : total (reload limit live proposed).2 ≤ limit := by
  unfold reload
  split <;> simp_all

theorem refused_is_atomic (limit : Nat) (live proposed : Allocation)
    (over : limit < total proposed) : reload limit live proposed = (false, live) := by
  simp [reload, Nat.not_le.mpr over]

def mib (n : Nat) := n * 1024 * 1024

-- Reconstruct the inputs as well as the outcomes so skipped or duplicate
-- transitions cannot pass by satisfying the limit in isolation.
def expected : List String := Id.run do
  let mut rows := []
  for limit in [mib 16, mib 24, mib 32] do
    let mut live : Allocation := (mib 8, 0)
    for a in [mib 1, mib 3, mib 8, mib 12] do
      let rest := limit - a
      for p in [(a, 0), (a, rest + 1), (a, rest), (limit + 1, 0),
                (a, rest - 1), (limit, 0)] do
        let (accepted, next) := reload limit live p
        let status := if accepted then "applied" else "refused"
        live := next
        rows := s!"BUDGET {limit} {p.1} {p.2} {status} {limit} {live.1} {live.2}" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw <| IO.userError "expected the Rust reload trace"
  let log ← IO.FS.readFile path
  let actual := (log.splitOn "\n").filter (·.startsWith "BUDGET ")
  unless actual.length == expected.length do
    throw <| IO.userError s!"expected {expected.length} reloads, got {actual.length}"
  for want in expected, got in actual do
    unless want == got do
      throw <| IO.userError s!"expected {want}, got {got}"
  IO.println s!"Lean verified {actual.length} Rust reload decisions and live budgets."
