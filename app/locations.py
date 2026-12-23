"""Создаем 100 локаций с изначальными рандомными параметрами."""
LOCATION_COUNT = 100
LOCATIONS = {
    f"loc-{n:03}": {
        "name": f"Зона {n:03}",
        "devices": tuple(f"loc-{n:03}-s{i}" for i in range(1,4)),
        "latitude": round(59.85 + ((n-1)//10)*0.012, 5),
        "longitude": round(30.20 + ((n-1)%10)*0.023, 5),
        "temperature": 15 + (n*7 % 130)/10,
        "humidity": 35 + (n*11 % 450)/10,
    } for n in range(1, LOCATION_COUNT+1)
}
DEVICE_LOCATION = {d: loc for loc, profile in LOCATIONS.items() for d in profile["devices"]}
INITIAL_BATTERIES = {d: round(3.35 + ((i*137)%800)/1000,3) for i,d in enumerate(DEVICE_LOCATION)}
