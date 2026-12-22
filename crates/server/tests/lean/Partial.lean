import Lean

-- Each row starts with a fresh account neighbourhood, aged exactly two
-- seconds before demand. Only facts surviving the 64-token pack count.
def expected (i : Nat) : String := Id.run do
  let mode := i % 8
  let filtered := i < 64
  let mixed := i / 8 % 2 == 1
  let matchesQuery := i / 32 % 2 == 0 && mode != 4
  let account := matchesQuery && i / 16 % 2 == 0
  let other := matchesQuery && (mixed || !filtered)
  let eligible := mode == 0 || mode == 1 || mode == 7
  let used := filtered && account && eligible
  let count := account.toNat + other.toNat
  let outcome := if used then "partial" else "miss"
  return s!"PARTIAL {i} {outcome} {count} {used.toNat}"

def main (args : List String) : IO Unit := do
  let [file] := args | throw (IO.userError "Expected one trace")
  let rows := ((← IO.FS.readFile file).splitOn "\n").filter (·.startsWith "PARTIAL ")
  unless rows.length == 128 do throw (IO.userError "Missing or extra cases")
  for row in rows, i in [:128] do
    unless row == expected i do throw (IO.userError s!"Expected {expected i}, got {row}")
  IO.println "Lean verified 128 partial-search outcomes, packed counts and promotions."
