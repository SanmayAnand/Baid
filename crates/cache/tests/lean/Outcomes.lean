import Lean

-- One key. A speculative put replaces any previous fill. A demand read
-- consumes at most one. A regular put, explicit removal or flush discards it.
structure Counts where
  filled : Nat := 0
  used : Nat := 0
  wasted : Nat := 0
  pending : Nat := 0

def step (s : Counts) (op : Nat) : Counts :=
  if op = 0 then ⟨s.filled + 1, s.used, s.wasted + s.pending, 1⟩
  else if op = 2 then ⟨s.filled, s.used + s.pending, s.wasted, 0⟩
  else ⟨s.filled, s.used, s.wasted + s.pending, 0⟩

def balanced (s : Counts) := s.filled = s.used + s.wasted + s.pending

theorem conservation (s : Counts) (op : Nat) (h : balanced s) : balanced (step s op) := by
  unfold balanced at *
  unfold step
  split
  · simp only
    omega
  · split <;> simp only <;> omega

def expected : List String := Id.run do
  let mut rows := []
  for trace in List.range (5 ^ 4) do
    let mut s : Counts := {}
    for i in List.range 4 do
      s := step s ((trace / (5 ^ i)) % 5)
      rows := s!"FILL {trace} {i} {s.filled} {s.used} {s.wasted} {s.pending}" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "expected Rust test log")
  let rows := ((← IO.FS.readFile path).splitOn "\n").filter (·.startsWith "FILL ")
  unless rows == expected do
    throw <| IO.userError s!"unexpected fill outcome or count ({rows.length} rows)"
  IO.println s!"Lean verified {rows.length} Rust cache transitions."
