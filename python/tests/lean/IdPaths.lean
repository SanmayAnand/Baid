import Lean

/- Generate the expected request targets independently of Python and HTTPX.
   A BAiD ID occupies one segment. Keep unreserved ASCII bytes except when
   the entire segment would mean the current or parent directory. -/
def hexDigit (n : Nat) : Char :=
  Char.ofNat (if n < 10 then 48 + n else 65 + n - 10)

def encodeByte (n : Nat) : String :=
  let c := Char.ofNat n
  if n < 128 && (c.isAlphanum || ['-', '.', '_', '~'].contains c) then
    String.singleton c
  else
    String.mk ['%', hexDigit (n / 16), hexDigit (n % 16)]

def segment (id : String) : String :=
  match id with
  | "." => "%2E"
  | ".." => "%2E%2E"
  | _ => String.join (id.toUTF8.data.toList.map fun b => encodeByte b.toNat)

def ids : List String :=
  (List.range 95).map (fun n => String.singleton (Char.ofNat (32 + n))) ++
  ["..", "...", "a.b", "%2E", "%2E%2E", "./..", "a/b ?#%", "café/雪", "🦀",
   String.mk (List.replicate 128 'a')]

def expected : List String := Id.run do
  let mut rows := []
  for client in ["async", "sync"] do
    for id in ids, i in [:ids.length] do
      let part := segment id
      rows := s!"SDK {client} {i} GET /v1/entities/{part}/history?limit=20" :: rows
      rows := s!"SDK {client} {i} DELETE /v1/sessions/{part}" :: rows
  return rows.reverse

def main (args : List String) : IO Unit := do
  let [path] := args | throw <| IO.userError "expected the SDK request trace"
  let log ← IO.FS.readFile path
  let actual := (log.splitOn "\n").filter (·.startsWith "SDK ")
  unless actual.length == expected.length do
    throw <| IO.userError s!"expected {expected.length} SDK requests, got {actual.length}"
  for want in expected, got in actual do
    unless want == got do
      throw <| IO.userError s!"expected {want}, got {got}"
  IO.println s!"Lean verified {actual.length} SDK request targets for {ids.length} IDs."
