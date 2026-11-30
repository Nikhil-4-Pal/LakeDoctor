import unittest
from lakedoctor.workload.spark_events import collect_group_metrics


def start(job, group, stages):
    return {'Event':'SparkListenerJobStart','Job ID':job,'Stage IDs':stages,
            'Properties':{'spark.jobGroup.id':group}}


def end(job, status='JobSucceeded'):
    return {'Event':'SparkListenerJobEnd','Job ID':job,'Job Result':{'Result':status}}


def stage(s, a=0, failure=None):
    return {'Event':'SparkListenerStageCompleted','Stage Info':{
        'Stage ID':s,'Stage Attempt ID':a,'Failure Reason':failure}}


def task(s, a=0, index=0, amount=100, reason='Success'):
    return {'Event':'SparkListenerTaskEnd','Stage ID':s,'Stage Attempt ID':a,
            'Task Info':{'Index':index}, 'Task End Reason':{'Reason':reason},
            'Task Metrics':{'Input Metrics':{'Bytes Read':amount,'Records Read':10},
                            'Executor Run Time':2}}


class SparkEventsTests(unittest.TestCase):
    def test_group_isolation_and_multiple_jobs(self):
        events=[start(1,'a',[1]),task(1),stage(1),end(1),
                start(2,'a',[2]),task(2,amount=200),stage(2),end(2),
                start(3,'b',[3]),task(3,amount=500),stage(3),end(3)]
        r,_=collect_group_metrics(events,['a','b','missing'])
        self.assertEqual(r['a']['input_bytes'],300)
        self.assertEqual(r['a']['job_count'],2)
        self.assertEqual(r['b']['input_bytes'],500)
        self.assertFalse(r['missing']['complete'])
        self.assertTrue(r['a']['complete'])

    def test_retries_and_duplicates(self):
        events=[start(1,'a',[1]),task(1,a=0,amount=900),stage(1,0,'failed'),
                task(1,a=1),task(1,a=1,amount=700),
                task(1,a=1,index=1,amount=40,reason='ExceptionFailure'),
                task(1,a=1,index=1,amount=50),stage(1,1),end(1)]
        r,_=collect_group_metrics(events,['a'])
        self.assertEqual(r['a']['input_bytes'],150)
        self.assertEqual(r['a']['task_count'],2)

    def test_shared_stage_not_double_counted(self):
        events=[start(1,'a',[1]),task(1),stage(1),end(1),start(2,'b',[1,2]),
                task(2,amount=200),stage(2),end(2)]
        r,_=collect_group_metrics(events,['a','b'])
        self.assertEqual(r['a']['input_bytes'],0)
        self.assertEqual(r['b']['input_bytes'],200)
        self.assertFalse(r['b']['complete'])

    def test_failed_job_and_missing_metrics(self):
        t=task(1); del t['Task Metrics']
        r,_=collect_group_metrics([start(1,'a',[1]),t,stage(1),end(1,'JobFailed')],['a'])
        self.assertEqual(r['a']['missing_task_metrics'],1)
        self.assertFalse(r['a']['complete'])


if __name__=='__main__':
    unittest.main()
