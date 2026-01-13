"""Downloads NYC TLC yellow taxi trip files and the zone lookup into data/raw.

Source: NYC Taxi & Limousine Commission trip record data
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
"""

import argparse
import os
import urllib.request

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"


def download(url: str, path: str) -> None:
    with urllib.request.urlopen(url) as response:
        expected = int(response.headers["Content-Length"])
        if os.path.exists(path) and os.path.getsize(path) == expected:
            print(f"  {os.path.basename(path)} already downloaded")
            return
        tmp = path + ".part"
        with open(tmp, "wb") as f:
            while chunk := response.read(1 << 20):
                f.write(chunk)
    if os.path.getsize(tmp) != expected:
        raise IOError(f"{url}: expected {expected} bytes, got {os.path.getsize(tmp)}")
    os.replace(tmp, path)
    print(f"  {os.path.basename(path)} ({expected / 1e6:.1f} MB)")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, default=2024)
    parser.add_argument("--months", type=int, nargs="*", default=list(range(1, 13)))
    parser.add_argument("--out", default="data/raw")
    args = parser.parse_args()

    os.makedirs(args.out, exist_ok=True)
    download(f"{BASE_URL}/misc/taxi_zone_lookup.csv", os.path.join(args.out, "taxi_zone_lookup.csv"))
    for month in args.months:
        name = f"yellow_tripdata_{args.year}-{month:02d}.parquet"
        download(f"{BASE_URL}/trip-data/{name}", os.path.join(args.out, name))


if __name__ == "__main__":
    main()
