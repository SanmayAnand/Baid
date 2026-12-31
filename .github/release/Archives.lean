import Lean

open System

-- Exercise the same command as the release job. Fixtures use the SHA-256 of "abc".
def platforms := ["aarch64-apple-darwin.tar.gz", "aarch64-unknown-linux-gnu.tar.gz",
  "x86_64-apple-darwin.tar.gz", "x86_64-pc-windows-msvc.zip", "x86_64-unknown-linux-gnu.tar.gz"]
def digest := "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
def emptyDigest := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

def checkBundle (root : FilePath) (mask : Nat) (fault := "") (index := 0) : IO Unit := do
  let builds := root / "builds"
  let dist := root / "dist"
  IO.FS.createDir builds
  let mut manifest := ""
  for platform in platforms, i in [:platforms.length] do
    if mask / (2 ^ i) % 2 == 0 then continue
    let defect := if i == index then fault else ""
    let folder := builds / ("build-" ++ ((platform.splitOn ".").headD ""))
    IO.FS.createDir folder
    let name := "baid-v1.2.3-" ++ platform
    let data := if defect == "empty" then "" else if defect == "changed" then "bad" else "abc"
    if defect != "missing archive" then IO.FS.writeFile (folder / name) data
    if defect == "extra file" then IO.FS.writeFile (folder / "extra") "unexpected"
    let hash := if defect == "empty" then emptyDigest else digest
    let file := if defect == "wrong name" then "../" ++ name else name
    let line := if platform.endsWith ".zip" then s!"{hash} *{file}\r\n" else s!"{hash}  {file}\n"
    if defect != "missing checksum" then
      IO.FS.writeFile (folder / (name ++ ".sha256")) (if defect == "duplicate" then line ++ line else line)
    manifest := manifest ++ s!"{digest}  {name}\n"
  if fault == "extra build" then IO.FS.createDir (builds / "build-extra")
  let tag := if fault == "wrong tag" then "v1.2.4" else "v1.2.3"
  let result ← IO.Process.output {cmd := "python3", args := #[".github/release/verify.py",
    tag, builds.toString, dist.toString]}
  let valid := mask == 31 && fault == ""
  unless (result.exitCode == 0) == valid && (← dist.pathExists) == valid do
    throw (IO.userError s!"unexpected result for {mask} {fault} {index}: {result.stderr}")
  if valid then
    unless (← IO.FS.readFile (dist / "SHA256SUMS")) == manifest && (← dist.readDir).size == 6 do
      throw (IO.userError "unexpected manifest or extra output")
    for platform in platforms do
      unless (← IO.FS.readFile (dist / ("baid-v1.2.3-" ++ platform))) == "abc" do
        throw (IO.userError s!"wrong bytes for {platform}")
    IO.FS.removeDirAll dist
  IO.FS.removeDirAll builds

def main : IO Unit := do
  let dir ← IO.Process.run {cmd := "mktemp", args := #["-d"]}
  let root := FilePath.mk dir.trim
  try
    for mask in [:32] do checkBundle root mask
    for fault in ["changed", "empty", "missing archive", "missing checksum",
                  "extra file", "wrong name", "duplicate"] do
      for i in [:platforms.length] do checkBundle root 31 fault i
    checkBundle root 31 "wrong tag"
    checkBundle root 31 "extra build"
    IO.println "Lean verified 32 platform subsets and 37 invalid release bundles."
  finally
    IO.FS.removeDirAll root
