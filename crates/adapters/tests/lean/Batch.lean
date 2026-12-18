import Lean

-- Four independent prefixes. Three point to the same memory and one is empty.
-- Each distinct prefix needs one listing, and all hits need just one object.
def expected : List String := Id.run do
  let mut rows := []
  for code in List.range (4 ^ 4) do
    let slots := (List.range 4).map fun i => code / (4 ^ i) % 4
    let hits := (List.range 4).filter fun i => slots.get! i != 3
    let mask := hits.foldl (fun n i => n + 2 ^ i) 0
    let lists := 4 - slots.eraseDups.length
    let gets := hits.length - 1
    rows := s!"BATCH {code} {mask} {lists} {gets}" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "expected Rust test log")
  let rows := ((← IO.FS.readFile path).splitOn "\n").filter (·.startsWith "BATCH ")
  unless rows == expected do
    throw <| IO.userError s!"wrong batch order or request savings ({rows.length} rows)"
  IO.println s!"Lean verified {rows.length} Rust read batches."
