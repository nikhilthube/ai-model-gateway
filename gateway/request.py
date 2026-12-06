from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class Message(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1, max_length=8192)


class Completion(BaseModel):
    model_config = ConfigDict(extra="forbid")
    model: Literal["gateway-chat"]
    messages: list[Message] = Field(min_length=1, max_length=32)
    max_tokens: int = Field(default=256, ge=1, le=2048)
    temperature: float = Field(default=0, ge=0, le=1)
    stream: bool = False

    @model_validator(mode="after")
    def limit_prompt(self):
        if sum(len(message.content.encode()) for message in self.messages) > 32768:
            raise ValueError("Total message text exceeds 32768 bytes")
        return self

    def quote(self, provider):
        # Conservative input envelope for the configured text models, including framing.
        input_envelope = 1024 + sum(64 + len(message.content.encode()) for message in self.messages)
        return provider.cost(input_envelope, self.max_tokens)
