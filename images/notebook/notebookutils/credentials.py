"""notebookutils.credentials

    getToken(audience)        your current access token (Poldrix has one sign-in for everything:
                              the catalog, the SQL endpoint, Studio's API), whatever the audience
    getSecret(vault, name)    not available: no Key Vault here. Database passwords live in workspace
                              Connections (pipeline Copy / Mirror steps use them)
"""
import poldrix


def getToken(audience: str = "") -> str:
    return poldrix.token()


def getSecret(akvName: str = "", secret: str = "", *_a) -> str:
    raise NotImplementedError("There's no Key Vault: keep database passwords in a workspace Connection "
                              "(Studio → Connections) and use them from pipeline Copy / Mirror steps")


def isValidToken(token: str) -> bool:
    import time
    return poldrix._exp(token) - time.time() > 0
