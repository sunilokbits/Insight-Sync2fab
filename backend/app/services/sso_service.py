"""Azure AD (Entra ID) SSO service using MSAL."""

import os
import logging
from typing import Optional

import msal

logger = logging.getLogger(__name__)

# ── Azure AD Configuration (set via env vars or defaults) ─────
# Register an App in Azure Portal → App registrations
# Set redirect URI to: https://<your-app>/auth/callback (or http://localhost:8013/auth/callback for local)
AZURE_AD_CLIENT_ID = os.getenv("AZURE_AD_CLIENT_ID", "")
AZURE_AD_CLIENT_SECRET = os.getenv("AZURE_AD_CLIENT_SECRET", "")
AZURE_AD_TENANT_ID = os.getenv("AZURE_AD_TENANT_ID", "common")
AZURE_AD_REDIRECT_PATH = "/auth/callback"

AUTHORITY = f"https://login.microsoftonline.com/{AZURE_AD_TENANT_ID}"
SCOPES = ["User.Read"]  # Basic profile info


def _get_msal_app() -> Optional[msal.ConfidentialClientApplication]:
    """Build MSAL confidential client. Returns None if not configured."""
    if not AZURE_AD_CLIENT_ID or not AZURE_AD_CLIENT_SECRET:
        return None
    return msal.ConfidentialClientApplication(
        AZURE_AD_CLIENT_ID,
        authority=AUTHORITY,
        client_credential=AZURE_AD_CLIENT_SECRET,
    )


def is_sso_configured() -> bool:
    """Check if Azure AD SSO env vars are set."""
    return bool(AZURE_AD_CLIENT_ID and AZURE_AD_CLIENT_SECRET)


def get_auth_url(redirect_uri: str) -> Optional[dict]:
    """
    Generate the Azure AD authorization URL.
    Returns dict with 'auth_uri' and 'state' or None if not configured.
    """
    app = _get_msal_app()
    if not app:
        return None
    flow = app.initiate_auth_code_flow(
        scopes=SCOPES,
        redirect_uri=redirect_uri,
    )
    if "auth_uri" not in flow:
        logger.error(f"Failed to build auth URL: {flow}")
        return None
    return flow


def complete_auth(flow: dict, auth_response: dict) -> Optional[dict]:
    """
    Exchange the auth code for tokens and retrieve user info.
    Returns dict with 'email', 'name' or None on failure.
    """
    app = _get_msal_app()
    if not app:
        return None
    result = app.acquire_token_by_auth_code_flow(flow, auth_response)
    if "error" in result:
        logger.error(f"SSO token error: {result.get('error_description', result.get('error'))}")
        return None

    # Extract user info from id_token_claims
    claims = result.get("id_token_claims", {})
    email = (
        claims.get("preferred_username")
        or claims.get("email")
        or claims.get("upn")
        or ""
    ).lower()
    name = claims.get("name", email.split("@")[0] if email else "User")

    if not email:
        logger.error("SSO: No email found in token claims")
        return None

    return {"email": email, "name": name}
