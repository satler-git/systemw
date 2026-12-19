//! Edit-token carrying save state.

use crate::SdkError;

/// Maximum edit-token length accepted by the host contract.
pub const MAX_EDIT_TOKEN_BYTES: usize = 4096;

/// Tracks the edit basis for one Content. Every successful save receipt
/// replaces the token even when the receipt omits a view, so a lost or
/// omitted view never strands the editor on an old basis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EditSession {
    content_id: [u8; 32],
    token: Vec<u8>,
    body_update_id: Option<[u8; 32]>,
    last_update_id: Option<[u8; 32]>,
}

impl EditSession {
    /// Creates a session from a fetched view. Display-only views have an
    /// empty edit token and are rejected; fetch with `edit_tokens = true`.
    pub fn from_view(
        content_id: &[u8],
        edit_token: &[u8],
        body_update_id: Option<&[u8]>,
    ) -> Result<Self, SdkError> {
        let content_id = id32(content_id, "content id")?;
        let token = token(edit_token)?;
        let body_update_id = body_update_id
            .map(|value| id32(value, "body update id"))
            .transpose()?;
        Ok(Self {
            content_id,
            token,
            body_update_id,
            last_update_id: None,
        })
    }

    /// Content ID this session edits.
    pub fn content_id(&self) -> &[u8; 32] {
        &self.content_id
    }

    /// Current opaque edit token (V2 or Harmion's 32-byte V1 fallback).
    pub fn token(&self) -> &[u8] {
        &self.token
    }

    /// Last known selected body version, when a view supplied it.
    pub fn body_update_id(&self) -> Option<&[u8; 32]> {
        self.body_update_id.as_ref()
    }

    /// Update ID created by the last successful save through this session.
    pub fn last_update_id(&self) -> Option<&[u8; 32]> {
        self.last_update_id.as_ref()
    }

    /// Replaces the basis from a fresh `get` view.
    pub fn refresh_from_view(
        &mut self,
        edit_token: &[u8],
        body_update_id: Option<&[u8]>,
    ) -> Result<(), SdkError> {
        self.token = token(edit_token)?;
        self.body_update_id = body_update_id
            .map(|value| id32(value, "body update id"))
            .transpose()?;
        Ok(())
    }

    /// Applies a successful save receipt. `edit_token` is always updated;
    /// `body_update_id` is updated only when the receipt carried a view.
    pub fn apply_receipt(
        &mut self,
        update_id: &[u8],
        edit_token: &[u8],
        body_update_id: Option<&[u8]>,
    ) -> Result<(), SdkError> {
        let update_id = id32(update_id, "update id")?;
        let edit_token = token(edit_token)?;
        let body_update_id = body_update_id
            .map(|value| id32(value, "body update id"))
            .transpose()?;
        self.token = edit_token;
        self.last_update_id = Some(update_id);
        if let Some(value) = body_update_id {
            self.body_update_id = Some(value);
        }
        Ok(())
    }

    /// Applies a receipt preserving the distinction between an omitted view
    /// (`view_body_update_id = None`, keep the old basis) and a view that
    /// carries no body update ID (`Some(None)`, clear it).
    pub fn apply_receipt_with_view(
        &mut self,
        update_id: &[u8],
        edit_token: &[u8],
        view_body_update_id: Option<Option<&[u8]>>,
    ) -> Result<(), SdkError> {
        let update_id = id32(update_id, "update id")?;
        let edit_token = token(edit_token)?;
        let parsed = view_body_update_id
            .map(|value| value.map(|id| id32(id, "body update id")).transpose())
            .transpose()?;
        self.token = edit_token;
        self.last_update_id = Some(update_id);
        match parsed {
            Some(body_update_id) => self.body_update_id = body_update_id,
            None => {}
        }
        Ok(())
    }
}

fn id32(value: &[u8], what: &str) -> Result<[u8; 32], SdkError> {
    value
        .try_into()
        .map_err(|_| SdkError::InvalidId(format!("{what} must be 32 bytes")))
}

fn token(value: &[u8]) -> Result<Vec<u8>, SdkError> {
    if value.is_empty() || value.len() > MAX_EDIT_TOKEN_BYTES {
        return Err(SdkError::InvalidEditToken(format!(
            "edit token must be 1..={MAX_EDIT_TOKEN_BYTES} bytes"
        )));
    }
    Ok(value.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_rotates_token_even_when_the_view_is_omitted() {
        let mut session = EditSession::from_view(&[1; 32], &[2; 48], Some(&[3; 32])).unwrap();
        assert_eq!(session.token(), &[2; 48]);
        // Variable-length V2 token accepted; variable token stays 48 bytes.
        session.apply_receipt(&[4; 32], &[5; 48], None).unwrap();
        assert_eq!(session.token(), &[5; 48]);
        assert_eq!(session.body_update_id(), Some(&[3; 32]));
        assert_eq!(session.last_update_id(), Some(&[4; 32]));

        // A receipt whose view is present refreshes body_update_id.
        session
            .apply_receipt(&[6; 32], &[7; 32], Some(&[8; 32]))
            .unwrap();
        assert_eq!(session.body_update_id(), Some(&[8; 32]));
    }

    #[test]
    fn display_only_views_and_bad_ids_are_rejected() {
        assert!(matches!(
            EditSession::from_view(&[1; 32], &[], None),
            Err(SdkError::InvalidEditToken(_))
        ));
        assert!(matches!(
            EditSession::from_view(&[1; 31], &[2; 32], None),
            Err(SdkError::InvalidId(_))
        ));
        let mut session = EditSession::from_view(&[1; 32], &[2; 32], None).unwrap();
        assert!(session.apply_receipt(&[3; 32], &[], None).is_err());
        let mut session = EditSession::from_view(&[1; 32], &[2; 32], None).unwrap();
        assert!(session.refresh_from_view(&[], None).is_err());
        session.refresh_from_view(&[9; 33], Some(&[3; 32])).unwrap();
        assert_eq!(session.body_update_id(), Some(&[3; 32]));
        // A view without a body_update_id clears a stale basis.
        session.refresh_from_view(&[9; 34], None).unwrap();
        assert_eq!(session.body_update_id(), None);
        let mut session = EditSession::from_view(&[1; 32], &[2; 32], Some(&[3; 32])).unwrap();
        // A present receipt view without an ID clears; an omitted view keeps.
        session
            .apply_receipt_with_view(&[4; 32], &[5; 32], Some(None))
            .unwrap();
        assert_eq!(session.body_update_id(), None);
        session
            .apply_receipt_with_view(&[4; 32], &[5; 32], Some(Some(&[8; 32])))
            .unwrap();
        assert_eq!(session.body_update_id(), Some(&[8; 32]));
        session
            .apply_receipt_with_view(&[4; 32], &[5; 32], None)
            .unwrap();
        assert_eq!(session.body_update_id(), Some(&[8; 32]));
    }
}
