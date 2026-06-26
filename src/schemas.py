from pydantic import BaseModel
from typing import Optional

class RideSchema(BaseModel):
    ride_id: str
    confirmation_number: str
    passenger_id: str
    driver_id: str
    vehicle_id: str
    pickup_location_id: str
    dropoff_location_id: str
    
    vehicle_type_id: int
    vehicle_make_id: int
    payment_method_id: int
    ride_status_id: int
    pickup_city_id: int
    dropoff_city_id: int
    cancellation_reason_id: int
    
    passenger_name: str
    passenger_email: str
    passenger_phone: str
    
    driver_name: str
    driver_rating: float
    driver_phone: str
    driver_license: str
    
    vehicle_model: str
    vehicle_color: str
    license_plate: str
    
    pickup_address: str
    pickup_latitude: float
    pickup_longitude: float
    dropoff_address: str
    dropoff_latitude: float
    dropoff_longitude: float
    
    distance_miles: float
    duration_minutes: int
    booking_timestamp: str
    pickup_timestamp: str
    dropoff_timestamp: str
    
    base_fare: float
    distance_fare: float
    time_fare: float
    surge_multiplier: float
    subtotal: float
    tip_amount: float
    total_fare: float
    
    rating: Optional[int]
