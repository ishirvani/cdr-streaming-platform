"""Download Spark Kafka connector jars into streaming/jars."""

from pathlib import Path
from urllib.request import urlretrieve

JARS = Path(__file__).resolve().parents[1] / "jars"
FILES = {
    "spark-sql-kafka-0-10_2.12-3.5.3.jar": "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar",
    "spark-token-provider-kafka-0-10_2.12-3.5.3.jar": "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar",
    "kafka-clients-3.4.1.jar": "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "spark-tags_2.12-3.5.3.jar": "https://repo1.maven.org/maven2/org/apache/spark/spark-tags_2.12/3.5.3/spark-tags_2.12-3.5.3.jar",
    "commons-pool2-2.11.1.jar": "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
    "lz4-java-1.8.0.jar": "https://repo1.maven.org/maven2/org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar",
    "slf4j-api-2.0.7.jar": "https://repo1.maven.org/maven2/org/slf4j/slf4j-api/2.0.7/slf4j-api-2.0.7.jar",
}


def main() -> None:
    JARS.mkdir(parents=True, exist_ok=True)
    for name, url in FILES.items():
        dest = JARS / name
        if dest.exists() and dest.stat().st_size > 1000:
            print("exists", name)
            continue
        print("download", name)
        urlretrieve(url, dest)
        print("saved", dest, dest.stat().st_size)


if __name__ == "__main__":
    main()
