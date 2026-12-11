-- The display version is derived from the recalled snapshot. Exact write ids distinguish
-- two facts that were both built from the same version.
structure Revision where
  id : Nat
  version : Nat

def readVersion (view : List Revision) : Nat :=
  view.foldl (fun best item => max best item.version) 0

def lost (previous : Revision) (view : List Revision) : Prop :=
  previous.id ∉ view.map Revision.id

theorem loss_of_unseen_ack (earlier later : Revision) (distinct : later.id ≠ earlier.id) :
    lost later [earlier] := by
  simpa [lost] using distinct

theorem no_loss_if_ack_was_returned (previous : Revision) (rest : List Revision) :
    ¬ lost previous (previous :: rest) := by
  simp [lost]

-- An acknowledgement can advance independently of the snapshot. The agent still builds v1.
example : readVersion [⟨1, 0⟩] + 1 = 1 := by decide
example : lost ⟨2, 1⟩ [⟨1, 0⟩] := by simp [lost]

-- Both writes can say v1. Seeing the first does not mean the agent saw the second.
example : lost ⟨3, 1⟩ [⟨2, 1⟩, ⟨1, 0⟩] := by simp [lost]
