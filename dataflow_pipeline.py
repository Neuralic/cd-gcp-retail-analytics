"""Demo-mode Apache Beam pipeline that reads JSON lines from stdin (simulated Pub/Sub)
and writes aggregated totals per region to a local CSV file. To convert this to GCP Dataflow:
- Replace the ReadFromText with ReadFromPubSub(topic='projects/YOUR_PROJECT/topics/retail-events')
- Use DataflowRunner and set project/temp_location/staging_location options.
- Replace local CSV write with WriteToBigQuery target.
"""

import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
import os
from datetime import datetime

OUTPUT_DIR = 'output'
os.makedirs(OUTPUT_DIR, exist_ok=True)
OUTPUT_FILE = os.path.join(OUTPUT_DIR, 'aggregated_by_region.csv')

class ParseEvent(beam.DoFn):
    def process(self, element):
        # element is a JSON string
        if isinstance(element, bytes):
            element = element.decode('utf-8')
        try:
            row = json.loads(element)
            yield row
        except Exception as e:
            # skip malformed
            return

class FormatForCsv(beam.DoFn):
    def process(self, element):
        region, total = element
        ts = datetime.utcnow().isoformat()
        yield f"{ts},{region},{total:.2f}\n"

def run(argv=None):
    options = PipelineOptions(streaming=True)
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        (p
         | 'ReadSimulated' >> beam.io.ReadFromText('sim_input.jsonl')
         | 'Parse' >> beam.ParDo(ParseEvent())
         | 'PairByRegion' >> beam.Map(lambda r: (r.get('region','UNKNOWN'), float(r.get('amount',0.0))))
         | 'SumPerRegion' >> beam.CombinePerKey(sum)
         | 'Format' >> beam.ParDo(FormatForCsv())
         | 'WriteCSV' >> beam.io.WriteToText(os.path.join(OUTPUT_DIR, 'agg'), file_name_suffix='.csv', shard_name_template='')
        )

if __name__ == '__main__':
    run()
