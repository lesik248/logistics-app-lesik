from enum import StrEnum


class ProviderType(StrEnum):
    EXTERNAL = "external"
    LOCAL = "local"


class VehicleType(StrEnum):
    TRUCK = "truck"
    VAN = "van"
    CAR = "car"