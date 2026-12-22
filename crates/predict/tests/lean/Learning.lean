import Lean

-- An eager fixed 4 by 4 table, independent of Rust's lazily aged sparse rows.
def query (i : Nat) := (i * 7 + i / 5 + i / 13) % 4

def weights (v : Array Nat) : String :=
  String.intercalate "," (v.toList.map toString)

-- Compare fractions by cross multiplication. Stable ties favour transitions,
-- then lower class IDs. A repeated key may consume only one slot.
abbrev Score := Nat × Nat × String × Nat

def insertScore (x : Score) : List Score → List Score
  | [] => [x]
  | y :: ys => if x.1 * y.2.1 > y.1 * x.2.1 then x :: y :: ys else y :: insertScore x ys

def order (q : Nat) (pop moves : Array Nat) : String := Id.run do
  let mut ranked : List Score := []
  for (row, scale, source) in [(moves, 10, "transition"), (pop, 7, "popularity")] do
    let denom := row.foldl max 0 + 1
    for i in [:4] do
      if i != q && row[i]! > 0 then
        ranked := insertScore (scale * row[i]!, denom, source, i) ranked
  let mut ids := []
  let mut labels := []
  for (_, _, source, i) in ranked do
    if ids.contains i then continue
    ids := i :: ids
    labels := s!"{source}={i}" :: labels
    if ids.length == 2 then break
  return String.intercalate "," labels.reverse

def expected : Array String := Id.run do
  let mut pop := Array.mkArray 4 0
  let mut moves := Array.mkArray 4 pop
  let mut rows := #[]
  for i in [:512] do
    if i % 64 == 0 then
      pop := pop.map (· / 2)
      moves := moves.map fun row => row.map (· / 2)
    let q := query i
    pop := pop.modify q (· + 1)
    if i % 11 != 0 then
      moves := moves.modify (query (i-1)) fun row => row.modify q (· + 1)
    rows := rows.push s!"LEARN {i} {weights pop} {weights moves[q]!} [{order q pop moves[q]!}]"
  return rows

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "expected Rust test log")
  let lines := (← IO.FS.readFile path).splitOn "\n"
  let actual := (lines.filter (·.startsWith "LEARN ")).toArray
  unless actual.size == expected.size do throw (IO.userError "missing or extra observations")
  for i in [:expected.size] do
    unless actual[i]! == expected[i]! do throw (IO.userError s!"wrong counts or ranking at step {i}")
  IO.println s!"Lean checked {actual.size} popularity and transition snapshots and rankings."
