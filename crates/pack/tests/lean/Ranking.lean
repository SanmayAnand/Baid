import Lean

structure Row where
  id : Nat
  score : Nat
  word : Nat
  cost : Nat
deriving BEq, Repr

def nat (s : String) : Except String Nat :=
  match s.toNat? with
  | some n => .ok n
  | none => .error s!"invalid natural {s}"

def parseRow (s : String) : Except String Row := do
  let [id, score, word, cost] ← (s.splitOn ",").mapM nat | throw "invalid input row"
  return ⟨id, score, word, cost⟩

-- Insert after existing ties. The implementation under test uses a stable sort.
def insertByScore (x : Row) : List Row → List Row
  | [] => [x]
  | y :: ys => if x.score > y.score then x :: y :: ys else y :: insertByScore x ys

def pack (limit : Nat) (input : List Row) : List Row × Nat := Id.run do
  let ranked := input.foldl (fun acc x => insertByScore x acc) []
  let mut kept : List Row := []
  let mut used := 0
  for row in ranked do
    if used + row.cost > limit then continue
    if kept.any (fun r => r.id == row.id || (r.word == row.word && r.cost == row.cost)) then continue
    kept := row :: kept
    used := used + row.cost
  return (kept.reverse, used)

def check (n : Nat) (line : String) : Except String Unit := do
  let [i, budget, rows, kept, tokens, dropped] := line.splitOn "|" | throw "bad PACK trace"
  let input ← (rows.splitOn " ").mapM parseRow
  let limit ← nat budget
  unless (← nat i) == n && input.length == 24 && limit ≥ 64 do throw "unexpected case"
  let (expected, used) := pack limit input
  let actual ← (kept.splitOn " ").mapM parseRow
  unless actual == expected && (← nat tokens) == used && (← nat dropped) == 24 - expected.length do
    throw s!"wrong order, contents or accounting in case {n}"

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "expected Rust trace")
  let mut count := 0
  for line in (← IO.FS.readFile path).splitOn "\n" do
    let [_, row] := line.splitOn "PACK|" | continue
    IO.ofExcept (check count row)
    count := count + 1
  unless count == 256 do throw (IO.userError s!"expected 256 cases, got {count}")
  IO.println s!"Lean verified {count} Rust packing cases."
