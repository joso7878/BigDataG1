from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy
from pyflink.datastream.functions import MapFunction
import json
import logging
import redis

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class CDCChangeEventProcessor(MapFunction):
    def map(self, value):
        try:
            change_event = json.loads(value)
            op = change_event.get('op')
            if not op:
                return None
            op_name = {
                'c': 'INSERT',
                'u': 'UPDATE',
                'd': 'DELETE',
                'r': 'READ (Snapshot)'
            }.get(op, f'UNKNOWN ({op})')
            before = change_event.get('before')
            after = change_event.get('after')
            source = change_event.get('source', {})
            table = source.get('table', 'unknown')
            schema_name = source.get('schema', 'unknown')
            logger.info(f"CDC Event: {op_name} on {schema_name}.{table}")
            return json.dumps({
                'op': op,
                'op_name': op_name,
                'before': before,
                'after': after,
                'raw_event': change_event
            })
        except Exception as e:
            logger.error(f"Error processing CDC event: {str(e)}")
            return None


class RedisSinkMapper(MapFunction):
    def open(self, runtime_context):
        self.r = redis.Redis(host='valkey', port=6379, db=0)
        logger.info("Conexao Redis aberta.")

    def map(self, value):
        try:
            event_data = json.loads(value)
            op = event_data.get('op')
            after = event_data.get('after')
            before = event_data.get('before')
            if op == 'c' and after:
                self.r.xadd("cdc_redis_stream", {
                    "id": str(after.get('id', '')),
                    "name": str(after.get('name', '')),
                    "operation": "INSERT"
                })
            elif op == 'u' and after:
                self.r.xadd("cdc_redis_stream", {
                    "id": str(after.get('id', '')),
                    "name": str(after.get('name', '')),
                    "old_name": str(before.get('name', '') if before else ''),
                    "operation": "UPDATE"
                })
            elif op == 'd' and before:
                self.r.xadd("cdc_redis_stream", {
                    "id": str(before.get('id', '')),
                    "operation": "DELETE"
                })
        except Exception as e:
            logger.error(f"Redis error: {str(e)}")
        return value

    def close(self):
        if hasattr(self, 'r'):
            self.r.close()
            logger.info("Conexao Redis fechada.")


def create_flink_cdc_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    kafka_source = KafkaSource.builder() \
        .set_bootstrap_servers("kafka:9092") \
        .set_topics("postgres.bigdata.cdc.public.teste") \
        .set_group_id("flink-cdc-consumer-3") \
        .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    cdc_stream = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "Kafka CDC Source"
    )

    processed_stream = cdc_stream \
        .filter(lambda x: x is not None and x.strip() != '') \
        .map(CDCChangeEventProcessor())

    filtered_stream = processed_stream.filter(lambda x: x is not None)
    filtered_stream.map(RedisSinkMapper())

    return env


create_flink_cdc_job().execute("Flink CDC Job")