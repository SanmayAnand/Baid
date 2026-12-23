import Lean

open Lean

/- Build a promtool test file from the two queries Grafana actually runs.
   Each process reports disjoint outcomes. Unresolved fills are part of
   the denominator, including when another process has no traffic. -/
structure Fills where
  used : Nat
  wasted : Nat
  pending : Nat

def Fills.total (f : Fills) := f.used + f.wasted + f.pending

def sumBy (field : Fills → Nat) : List Fills → Nat
  | [] => 0
  | x :: xs => field x + sumBy field xs

def combine (xs : List Fills) : Fills :=
  ⟨sumBy Fills.used xs, sumBy Fills.wasted xs, sumBy Fills.pending xs⟩

theorem accounted (xs : List Fills) : (combine xs).total = sumBy Fills.total xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp [combine, sumBy, Fills.total] at ih ⊢
    omega

-- Keep expected samples exact. Reject fixtures that would need rounding.
def ratio (n total : Nat) : Except String Json := do
  let d := max total 1
  unless n * 1000 % d == 0 do throw "expected an exact fraction in thousandths"
  return Json.num ⟨Int.ofNat (n * 1000 / d), 3⟩

def samples (job server : String) (f : Fills) : Except String (List Json) := do
  let metrics := [("fills_total", toJson f.total), ("used_total", toJson f.used),
    ("wasted_total", toJson f.wasted), ("pending", toJson f.pending),
    ("precision_ratio", ← ratio f.used f.total), ("waste_ratio", ← ratio f.wasted f.total)]
  return metrics.map fun (name, value) =>
    let labels := "{job=\"" ++ job ++ "\",instance=\"" ++ server ++ "\"}"
    Json.mkObj [("series", toJson ("baid_prefetch_" ++ name ++ labels)),
                ("values", toJson value.compress)]

def fixtures : List (String × List Fills) :=
  [("no fills", [⟨0, 0, 0⟩]),
   ("single process", [⟨1, 2, 1⟩]),
   ("different maxima", [⟨1, 0, 0⟩, ⟨0, 9, 0⟩]),
   ("different traffic", [⟨0, 1, 0⟩, ⟨9, 0, 0⟩]),
   ("pending only", [⟨0, 0, 4⟩, ⟨0, 0, 0⟩]),
   ("mixed outcomes", [⟨1, 1, 2⟩, ⟨3, 0, 1⟩, ⟨0, 0, 0⟩])]

def tests (board : Json) : Except String Json := do
  let panels ← board.getObjValAs? (List Json) "panels"
  let [panel] := panels.filter (fun p => (p.getObjValAs? Nat "id").toOption == some 11)
    | throw "expected engine panel 11"
  let targets ← panel.getObjValAs? (List Json) "targets"
  let query := fun (label : String) => do
    let [target] := targets.filter fun t =>
      ((t.getObjValAs? String "legendFormat").toOption.getD "").startsWith label
      | throw s!"expected one {label} query"
    target.getObjValAs? String "expr"
  let precision ← query "precision"
  let waste ← query "waste"
  let mut cases := #[]
  for (name, xs) in fixtures do
    -- An unrelated job must never change the panel.
    let mut input ← samples "other" "ignored" ⟨5, 0, 0⟩
    for f in xs, i in [:xs.length] do
      input := input ++ (← samples "baid" (toString i) f)
    let all := combine xs
    let expected := fun (expr : String) (value : Json) =>
      let sample := Json.mkObj [("labels", toJson "{}"), ("value", value)]
      Json.mkObj [("expr", toJson expr), ("eval_time", toJson "0m"),
                  ("exp_samples", toJson [sample])]
    let checks := [expected precision (← ratio all.used all.total),
                   expected waste (← ratio all.wasted all.total)]
    cases := cases.push (Json.mkObj [("name", toJson name), ("input_series", toJson input),
                                    ("promql_expr_test", toJson checks)])
  return Json.mkObj [("tests", toJson cases)]

def main (args : List String) : IO Unit := do
  let [board, output] := args | throw <| IO.userError "expected engine.json and output path"
  let input ← IO.ofExcept (Json.parse (← IO.FS.readFile board))
  IO.FS.writeFile output (← IO.ofExcept (tests input)).compress
  IO.println s!"Lean generated {fixtures.length * 2} checks for the dashboard queries."
