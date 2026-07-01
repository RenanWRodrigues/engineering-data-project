from pydantic import BaseModel, ConfigDict


class RawUserCoordinates(BaseModel):
    model_config = ConfigDict(extra="allow")

    lat: str | None = None
    lng: str | None = None


class RawUserAddress(BaseModel):
    model_config = ConfigDict(extra="allow")

    address: str | None = None
    city: str | None = None
    state: str | None = None
    country: str | None = None
    postalCode: str | None = None
    coordinates: RawUserCoordinates | None = None


class RawUserCompany(BaseModel):
    model_config = ConfigDict(extra="allow")

    department: str | None = None
    name: str | None = None
    title: str | None = None


class RawUserBank(BaseModel):
    model_config = ConfigDict(extra="allow")

    cardExpire: str | None = None
    cardNumber: str | None = None
    cardType: str | None = None
    currency: str | None = None
    iban: str | None = None


class RawUser(BaseModel):
    """Raw user record from dummyjson.com — schema preserved as-is from the API."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int
    firstName: str | None = None
    lastName: str | None = None
    maidenName: str | None = None
    age: int | None = None
    gender: str | None = None
    email: str | None = None
    phone: str | None = None
    username: str | None = None
    birthDate: str | None = None
    bloodGroup: str | None = None
    height: float | None = None
    weight: float | None = None
    image: str | None = None
    address: RawUserAddress | None = None
    company: RawUserCompany | None = None
    bank: RawUserBank | None = None
