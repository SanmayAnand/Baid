import Lean

/- One entity in one tenant. The planner recalls the initially empty history,
   then the coder writes one or more times. Only recall updates the planner's
   view in this schedule. A refused write must never enter the history. -/
structure Write where
  writer : String
  stale : Bool := false

structure State where
  history : List Write := []
  seen : Nat := 0

inductive Op where
  | recall
  | coderWrite
  | plannerWrite
  | why (caller : String) (limit : Option Nat := none)

def describe : Op → String
  | .recall => "planner.recall"
  | .coderWrite => "coder.remember"
  | .plannerWrite => "planner.remember"
  | .why caller limit => caller ++ ".why" ++ (limit.map (fun n => s!".{n}")).getD ""

-- A stale planner write missed the most recent coder write. Both names
-- must be relative to the agent asking, including the author after '!'.
def render (caller : String) (limit : Nat) (history : List Write) : String :=
  let who := fun writer => if writer == caller then "you" else writer
  let entry := fun (w : Write) => who w.writer ++ (if w.stale then "!" ++ who "coder" else "")
  if limit == 0 || limit > 200 then "invalid"
  else if history.isEmpty then "empty"
  else String.intercalate "," ((history.take limit).map entry ++
    if history.length > limit then ["more"] else [])

def step (protect : Bool) (s : State) : Op → State × String
  | .why caller limit => (s, render caller (limit.getD 20) s.history)
  | .recall => ({ s with seen := s.history.length }, if s.history.isEmpty then "empty" else "present")
  | .coderWrite => ({ s with history := { writer := "coder" } :: s.history }, "saved")
  | .plannerWrite =>
    let stale := s.seen < s.history.length
    if protect && stale then (s, "refused")
    else ({ s with history := { writer := "planner", stale := stale } :: s.history },
          if stale then "warned" else "saved")

theorem why_read_only (protect : Bool) (s : State) (caller : String) (limit : Option Nat) :
    (step protect s (.why caller limit)).1 = s := rfl

theorem refused_unchanged (s : State) (behind : s.seen < s.history.length) :
    step true s .plannerWrite = (s, "refused") := by
  simp [step, behind]

def schedule (depth : Nat) : List Op :=
  [.why "planner", .recall] ++ List.replicate depth .coderWrite ++
  [.why "planner", .plannerWrite, .why "coder", .recall, .plannerWrite, .why "planner"] ++
  [0, 1, 200, 201].map (fun n => .why "planner" (some n))

-- Generate the entire schedule independently. Dropped, duplicate and
-- reordered results must fail even if each individual result looks valid.
def expected : List String := Id.run do
  let mut rows := []
  for depth in [1, 20] do
    for mode in ["shadow", "protect"] do
      let mut s : State := {}
      for op in schedule depth do
        let (next, result) := step (mode == "protect") s op
        rows := s!"MCP {depth} {mode} {describe op} {result}" :: rows
        s := next
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw <| IO.userError "expected the Rust MCP trace"
  let log ← IO.FS.readFile path
  let actual := (log.splitOn "\n").filter (·.startsWith "MCP ")
  unless actual.length == expected.length do
    throw <| IO.userError s!"expected {expected.length} MCP results, got {actual.length}"
  for want in expected, got in actual do
    unless want == got do
      throw <| IO.userError s!"expected {want}, got {got}"
  IO.println s!"Lean verified {actual.length} MCP results across shadow and protect."
