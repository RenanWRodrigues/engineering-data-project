from pydantic import BaseModel, ConfigDict


class RawCommentUser(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int | None = None
    username: str | None = None
    fullName: str | None = None


class RawComment(BaseModel):
    """Raw comment record from dummyjson.com — schema preserved as-is from the API."""

    model_config = ConfigDict(extra="allow")

    id: int
    body: str | None = None
    postId: int | None = None
    likes: int | None = None
    user: RawCommentUser | None = None
