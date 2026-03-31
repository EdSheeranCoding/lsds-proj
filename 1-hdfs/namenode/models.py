from pydantic import BaseModel


class CreateFileRequest(BaseModel):
    file_name: str


class BlockInfo(BaseModel):
    file_name: str
    block_number: int


class BlockReportRequest(BaseModel):
    datanode_id: str
    blocks: list[BlockInfo]
