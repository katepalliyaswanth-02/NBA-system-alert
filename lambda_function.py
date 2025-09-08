# lambda_function.py
import os
import json
import urllib.request
import datetime
import logging
import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN")
SPORTSDATA_API_KEY = os.environ.get("SPORTSDATA_API_KEY")
REGION = os.environ.get("AWS_REGION", "us-east-1")

if not SNS_TOPIC_ARN or not SPORTSDATA_API_KEY:
    raise Exception("Missing SNS_TOPIC_ARN or SPORTSDATA_API_KEY environment variables")

sns = boto3.client("sns", region_name=REGION)

def fetch_games_by_date(date_iso):
    url = f"https://api.sportsdata.io/v3/nba/scores/json/GamesByDate/{date_iso}"
    req = urllib.request.Request(url, headers={"Ocp-Apim-Subscription-Key": SPORTSDATA_API_KEY})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.load(resp)

def format_games_message(games):
    if not games:
        return "No NBA games found for today."
    lines = []
    for g in games:
        away = g.get("AwayTeam") or "AWAY"
        home = g.get("HomeTeam") or "HOME"
        away_score = g.get("AwayTeamScore")
        home_score = g.get("HomeTeamScore")
        status = g.get("Status") or g.get("GameStatus") or "Unknown"
        # scores could be None if game not started
        away_s = str(away_score) if away_score is not None else "-"
        home_s = str(home_score) if home_score is not None else "-"
        lines.append(f"{away} {away_s} - {home} {home_s} ({status})")
    return "\n".join(lines)

def publish_to_sns(subject, message):
    resp = sns.publish(TopicArn=SNS_TOPIC_ARN, Message=message, Subject=subject)
    logger.info("Published to SNS: %s", resp.get("MessageId"))
    return resp

def lambda_handler(event, context):
    # use UTC date (ISO): YYYY-MM-DD
    today = datetime.datetime.utcnow().date().isoformat()
    logger.info("Fetching games for %s", today)
    try:
        games = fetch_games_by_date(today)
    except Exception as e:
        logger.exception("Failed fetching games")
        publish_to_sns("NBA Score Fetcher: ERROR", f"Failed to fetch data: {e}")
        raise

    message = format_games_message(games)
    subject = f"NBA Scores for {today}"
    publish_to_sns(subject, message)
    return {"statusCode": 200, "body": subject}
