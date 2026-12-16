import Lean

open Lean

def attr (item : Json) (name valueType : String) : Except String String := do
  let attrs ← item.getObjValAs? (List Json) "attributes"
  let [entry] := attrs.filter (fun a => (a.getObjValAs? String "key").toOption == some name)
    | throw s!"expected one {name} attribute"
  (← entry.getObjVal? "value").getObjValAs? String valueType

def check (capture : Json) : Except String Unit := do
  let batches ← capture.getObjValAs? (List Json) "batches"
  let mut spans : List Json := []
  for batch in batches do
    for rs in (← batch.getObjValAs? (List Json) "resourceSpans") do
      unless (← attr (← rs.getObjVal? "resource") "service.name" "stringValue") == "baid" do
        throw "unexpected service"
      for scope in (← rs.getObjValAs? (List Json) "scopeSpans") do
        spans := spans ++ (← scope.getObjValAs? (List Json) "spans")
  unless ((toJson spans).compress.splitOn "private-").length == 1 do throw "request data in spans"
  let roots := spans.filter fun s => (s.getObjValAs? String "name").toOption == some "http.request"
  let mut requests := [("POST","/v1/remember","200"), ("POST","/v1/recall","200"),
    ("POST","/v1/recall","200"), ("POST","/v1/recall","400"), ("GET","unmatched","404"),
    ("DELETE","/v1/sessions/{session_id}","204"), ("GET","/metrics","200")]
  for r in roots do
    unless (← r.getObjValAs? Nat "kind") == 2 do throw "expected server span"
    let key := (← attr r "http.request.method" "stringValue", ← attr r "http.route" "stringValue",
      ← attr r "http.response.status_code" "intValue")
    unless requests.contains key do throw s!"unexpected request {key}"
    requests := requests.erase key
  unless requests.isEmpty do throw s!"missing requests {requests}"
  let mut operations := ["baid.remember", "baid.recall", "baid.recall", "baid.recall"]
  let mut outcomes : List String := []
  for s in spans do
    let name ← s.getObjValAs? String "name"
    if name == "http.request" then continue
    unless operations.contains name do throw s!"unexpected operation {name}"
    operations := operations.erase name
    let parent ← s.getObjValAs? String "parentSpanId"
    let trace ← s.getObjValAs? String "traceId"
    let [root] := roots.filter (fun r => (r.getObjValAs? String "traceId").toOption == some trace &&
                                          (r.getObjValAs? String "spanId").toOption == some parent)
      | throw "operation missing its parent HTTP span"
    let route ← attr root "http.route" "stringValue"
    if name == "baid.recall" then
      unless route == "/v1/recall" do throw "incorrect recall parent"
      let value ← attr s "baid.cache.outcome" "stringValue"
      let status ← attr root "http.response.status_code" "intValue"
      unless (value == "error") == (status == "400") do throw "outcome differs from HTTP response"
      outcomes := value :: outcomes
    else
      unless route == "/v1/remember" do throw "incorrect remember parent"
      unless trace == "0123456789abcdef0123456789abcdef" &&
             (← root.getObjValAs? String "parentSpanId") == "0123456789abcdef" do
        throw "incoming trace context was lost"
  unless operations.isEmpty do throw "missing engine operations"
  let metrics := (← capture.getObjValAs? String "metrics").splitOn "\n"
  for (name, expected) in [("hit",1), ("miss",1), ("error",1), ("stale",0), ("partial",0)] do
    let actual := (outcomes.filter (· == name)).length
    unless actual == expected do throw s!"{name}: expected {expected} spans, found {actual}"
    let line := "baid_recalls_total{outcome=\"" ++ name ++ "\"} " ++ toString actual
    let series := metrics.filter (·.startsWith ("baid_recalls_total{outcome=\"" ++ name ++ "\"} "))
    unless series == [line] do throw s!"scrape differs from spans: {line}"

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "Usage: lean --run Telemetry.lean CAPTURE.json")
  let data ← IO.ofExcept (Json.parse (← IO.FS.readFile path))
  IO.ofExcept (check data)
  IO.println "Lean verified 7 HTTP spans, 4 engine spans, parent links, and 5 Prometheus samples."
