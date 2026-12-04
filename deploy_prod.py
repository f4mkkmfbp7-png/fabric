import os
from pathlib import Path

from azure.identity import ClientSecretCredential
from fabric_cicd import FabricWorkspace, publish_all_items

workspace_id = os.environ["FABRIC_PROD_WORKSPACE_ID"]
repo_dir = str(Path(__file__).resolve().parent / "fabric")

credential = ClientSecretCredential(
    tenant_id=os.environ["AZURE_TENANT_ID"],
    client_id=os.environ["AZURE_CLIENT_ID"],
    client_secret=os.environ["AZURE_CLIENT_SECRET"],
)

target_workspace = FabricWorkspace(
    workspace_id=workspace_id,
    environment="PROD",
    repository_directory=repo_dir,
    item_type_in_scope=["Notebook", "DataPipeline"],
    token_credential=credential,
)

publish_all_items(target_workspace)