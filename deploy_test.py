from pathlib import Path
from azure.identity import DeviceCodeCredential
from fabric_cicd import FabricWorkspace, publish_all_items

WORKSPACE_ID = "0c1994cd-f4f2-4437-9fe6-3e3a1d419f09"
REPO_DIR = str(Path(__file__).resolve().parent / "fabric")

credential = DeviceCodeCredential()

target_workspace = FabricWorkspace(
    workspace_id=WORKSPACE_ID,
    environment="TEST",
    repository_directory=REPO_DIR,
    item_type_in_scope=["Notebook", "DataPipeline"],
    token_credential=credential,
)

publish_all_items(target_workspace)