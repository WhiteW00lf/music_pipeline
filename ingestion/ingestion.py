import datetime
import json
import os
import time
import boto3
import pandas as pd
import requests
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from numpy import rint
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

load_dotenv()

API_KEY = os.getenv("API_KEY")
BUCKET_NAME = "music-lastfm"
REQUEST_TIMEOUT = 10  # seconds, (connect, read) handled as a single value by requests
s3 = boto3.client('s3')
s4 = boto3.resource('s3')

session = requests.Session()
retries = Retry(
    total=5,
    backoff_factor=1,  # 1s, 2s, 4s, 8s, 16s between attempts
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
)
session.mount("https://", HTTPAdapter(max_retries=retries))
session.mount("http://", HTTPAdapter(max_retries=retries))

artists = [
    "cher", "madonna", "britney spears", "rihanna", "lady gaga", "beyonce",
    "katy perry", "taylor swift", "ariana grande", "selena gomez",
    "dua lipa", "billie eilish", "shakira", "jennifer lopez",
]

artist_songs = {
    "cher": [
        "Believe", "If I Could Turn Back Time", "Strong Enough", "Gypsys, Tramps & Thieves",
        "Dark Lady", "Half-Breed", "The Shoop Shoop Song (It's in His Kiss)",
        "Just Like Jesse James", "All or Nothing", "Walking in Memphis"
    ],
    "madonna": [
        "Like a Virgin", "Vogue", "Material Girl", "Papa Don't Preach", "Like a Prayer",
        "Holiday", "Frozen", "Hung Up", "La Isla Bonita", "Express Yourself"
    ],
    "britney spears": [
        "...Baby One More Time", "Oops!... I Did It Again", "Toxic", "Womanizer",
        "Piece of Me", "Circus", "Gimme More", "Stronger", "Lucky", "I'm a Slave 4 U"
    ],
    "rihanna": [
        "Umbrella", "Diamonds", "Work", "We Found Love", "Only Girl (In the World)",
        "Don't Stop the Music", "Disturbia", "S&M", "Stay", "Needed Me"
    ],
    "lady gaga": [
        "Poker Face", "Bad Romance", "Just Dance", "Shallow", "Born This Way",
        "Telephone", "Alejandro", "Rain on Me", "Applause", "Paparazzi"
    ],
    "beyonce": [
        "Halo", "Single Ladies (Put a Ring on It)", "Crazy in Love", "Irreplaceable",
        "Formation", "Drunk in Love", "Love on Top", "Run the World (Girls)",
        "Break My Soul", "Texas Hold 'Em"
    ],
    "katy perry": [
        "Roar", "Firework", "Teenage Dream", "California Gurls", "Dark Horse",
        "I Kissed a Girl", "Hot n Cold", "Last Friday Night (T.G.I.F.)", "Chained to the Rhythm", "Part of Me"
    ],
    "taylor swift": [
        "Love Story", "Shake It Off", "Blank Space", "Cardigan", "Anti-Hero",
        "You Belong with Me", "Bad Blood", "Look What You Made Me Do", "Cruel Summer", "Style"
    ],
    "ariana grande": [
        "Thank U, Next", "7 Rings", "Problem", "No Tears Left to Cry", "Break Free",
        "Side to Side", "Into You", "God Is a Woman", "Positions", "One Last Time"
    ],
    "selena gomez": [
        "Come & Get It", "Good for You", "Lose You to Love Me", "Same Old Love",
        "Naturally", "Love You Like a Love Song", "Bad Liar", "Who Says", "Slow Down", "Single Soon"
    ],
    "dua lipa": [
        "New Rules", "Don't Start Now", "Levitating", "One Kiss", "IDGAF",
        "Physical", "Be the One", "Break My Heart", "Houdini", "Training Season"
    ],
    "billie eilish": [
        "Bad Guy", "Ocean Eyes", "Happier Than Ever", "Lovely", "Everything I Wanted",
        "Therefore I Am", "When the Party's Over", "Birds of a Feather", "What Was I Made For?", "Bury a Friend"
    ],
    "shakira": [
        "Whenever, Wherever", "Hips Don't Lie", "Waka Waka (This Time for Africa)",
        "La Tortura", "Underneath Your Clothes", "Try Everything", "Suerte (Whenever, Wherever)",
        "Objection (Tango)", "Chantaje", "Loba"
    ],
    "jennifer lopez": [
        "Jenny from the Block", "On the Floor", "Waiting for Tonight", "Ain't It Funny",
        "Love Don't Cost a Thing", "If You Had My Love", "Let's Get Loud", "I'm Real",
        "Play", "Booty"
    ]
}


def _write_dlq(artist, track, reason):
    s4.Object(
        BUCKET_NAME, f"dlq/dt={datetime.date.today()}/{artist}/{track}.txt"
    ).put(Body=f"Failed to fetch data for {artist} - {track}. Reason: {reason}")


def already_uploaded(key):
    try:
        s3.head_object(Bucket=BUCKET_NAME, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return False
        raise


def get_track_info(artist, track):
    key = f"raw/dt={datetime.date.today()}/{artist}/{track}.json"
    if already_uploaded(key):
        print(f"Skipping {artist} - {track}, already uploaded")
        return

    params = {
        "method": "track.getInfo",
        "api_key": API_KEY,
        "artist": artist,
        "track": track,
        "format": "json",
    }
    try:
        response = session.get(
            "https://ws.audioscrobbler.com/2.0/", params=params, timeout=REQUEST_TIMEOUT
        )
    except requests.RequestException as e:
        _write_dlq(artist, track, f"request failed after retries: {e}")
        return

    if response.status_code == 200:
        try:
            data = response.json()
        except json.JSONDecodeError as e:
            _write_dlq(artist, track, f"JSON decode error: {e}")
            return
        if 'error' in data:
            _write_dlq(artist, track, f"API error: {data['error']}")
            return
        jsonfile = json.dumps(data)
        s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=jsonfile)
        print(f"Data for {artist} - {track} uploaded to S3")
    else:
        _write_dlq(artist, track, f"HTTP {response.status_code}")


if __name__ == "__main__":
    if not API_KEY:
        raise ValueError("API_KEY is not set in the environment variables.")
    for each_artist in artists:
        for each_song in artist_songs[each_artist]:
            get_track_info(each_artist, each_song)
            time.sleep(6)  # Add a delay to avoid overwhelming the API
    print("Data ingestion completed.")
