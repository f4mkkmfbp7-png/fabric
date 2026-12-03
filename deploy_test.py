import os
from pathlib import Path

from azure.identity import ClientSecretCredential, DeviceCodeCredential
from fabric_cicd import FabricWorkspace, publish_all_items

WORKSPACE_ID = os.environ.get(
    "FABRIC_TEST_WORKSPACE_ID",
    "0c1994cd-f4f2-4437-9fe6-3e3a1d419f09",
)
REPO_DIR = str(Path(__file__).resolve().parent / "fabric")

tenant_id = os.environ.get("AZURE_TENANT_ID")
client_id = os.environ.get("AZURE_CLIENT_ID")
client_secret = os.environ.get("AZURE_CLIENT_SECRET")

if tenant_id and client_id and client_secret:
    credential = ClientSecretCredential(
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )
else:
    credential = DeviceCodeCredential()

target_workspace = FabricWorkspace(
    workspace_id=WORKSPACE_ID,
    environment="TEST",
    repository_directory=REPO_DIR,
    item_type_in_scope=["Notebook", "DataPipeline"],
    token_credential=credential,
)

publish_all_items(target_workspace)