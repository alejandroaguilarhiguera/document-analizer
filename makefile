

create-topic:
	docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic document-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
list-topics:
	docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
install:
	python -m pip install -r requirements.txt
run-consumer:
	op run --env-file=.env.tpl -- main.py
run-producer:
	op run --env-file=.env.tpl -- producer.py