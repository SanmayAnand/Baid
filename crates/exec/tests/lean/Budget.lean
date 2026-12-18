import Lean

-- Integer reference model. With a rate in half-calls/second and gaps in
-- milliseconds, 2,000 credit units pay for exactly one backend call.
def spend (credit : Nat) := if credit ≥ 2000 then 2000 else 0

theorem conservation (credit : Nat) :
    credit - spend credit + spend credit = credit := by
  unfold spend
  split <;> omega

def expected : List String := Id.run do
  let mut rows := []
  for rate in [1, 2, 3, 4, 5, 7, 8, 20, 40] do
    for cap in [1, 2, 4, 8] do
      let limit := 2000 * min cap ((rate + 1) / 2)
      let mut credit := limit
      let mut ok := 0
      let mut i := 0
      for _ in List.range 3 do
        for gap in [0, 0, 0, 0, 0, 1, 49, 50, 150, 249, 1, 499, 1, 999, 1, 2000, 10000, 0, 0, 0] do
          credit := min limit (credit + gap * rate)
          ok := ok + spend credit / 2000
          credit := credit - spend credit
          rows := s!"BUDGET {rate} {cap} {i} {ok} {i + 1 - ok}" :: rows
          i := i + 1
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "expected Rust test log")
  let rows := ((← IO.FS.readFile path).splitOn "\n").filter (·.startsWith "BUDGET ")
  unless rows == expected do
    throw <| IO.userError s!"unexpected budget decision or count ({rows.length} rows)"
  IO.println s!"Lean verified {rows.length} Rust budget decisions."
