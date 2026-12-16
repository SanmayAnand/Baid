import Lean

-- The score in thousandths for zero-based rank r.
def score (r : Nat) : Nat := 2000 / (r + 2)

theorem decreasing (r : Nat) : score (r + 1) ≤ score r := by
  unfold score
  apply (Nat.le_div_iff_mul_le (by omega)).mpr
  exact Nat.le_trans (Nat.mul_le_mul_left _ (show r + 2 ≤ r + 1 + 2 by omega))
    (Nat.div_mul_le_self _ _)

-- Each of four slots is absent or one of four entity IDs. Preserve first
-- occurrence order and apply the budget only after removing duplicates.
def expected : List String := Id.run do
  let mut rows := []
  for code in List.range 625 do
    let slots := (List.range 4).map (fun i => code / (5 ^ i) % 5)
    let ids := slots.foldl (fun xs x => if x == 0 || xs.contains x then xs else xs ++ [x]) ([] : List Nat)
    for k in List.range 5 do
      let pairs := (ids.take k).enum.map (fun (r, id) => s!"{id}={score r}")
      let contents := String.intercalate "," pairs
      rows := s!"RANK {code} {k} [{contents}]" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw <| IO.userError "expected Rust test log"
  let log ← IO.FS.readFile path
  let rows := (log.splitOn "\n").filter (·.startsWith "RANK ")
  unless rows == expected do
    throw <| IO.userError s!"unexpected ranking or count: {rows.length} rows, expected {expected.length}"
  IO.println s!"Lean verified {rows.length} Rust neighbourhood rankings."
