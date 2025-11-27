
import requests
import os
import argparse
import json
from datetime import datetime, timedelta, timezone
import time
import threading
import traceback
import iperf3

from mqtt_interface import MQTTInterface, PayloadModel
from opcua_interface import OPCUAInterface, OpcenterInterface
from iih import IIHAPI


def read_parameter(jsonfile):
    with open(jsonfile) as params:
        data = json.load(params)
        return data

parser = argparse.ArgumentParser()
parser.add_argument('--devenv', action='store_true')
args = parser.parse_args()
devenv = args.devenv
UTC = timezone.utc


if devenv:
    print("***** Using remote dev. environment *****")
    MQTT_USER = 'edge' 
    MQTT_PASSWORD = 'edge'
    OPCUA_IP = '10.19.1.61'
    OPCUA_PORT = 62520
    MQTT_IP = '10.19.1.61'
    IIH_IP = '10.19.1.61'
    MQTT_PORT = 9883
    LOGS_TOPIC = 'ie/d/j/simatic/v1/iih-aggregator-wizard/logs'
    UI_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui'
    UI_INPUT_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui/input'
    UI_OUTPUT_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui/output'
    IIH_USER = 'SiGreen.client@wvsc.berlin'
    IIH_PASSWORD = 'SiGREEN@WvSC2025'

else:
    print("***** Using remote production environment *****")
    try:
        params = read_parameter('/cfg-data/mqtt-config.json')
        MQTT_USER = params['MQTT_USER']
        MQTT_PASSWORD = params['MQTT_PASSWORD']
        MQTT_IP = params['MQTT_IP']
        MQTT_PORT = int(params['MQTT_PORT'])
        IIH_USER = 'SiGreen.client@wvsc.berlin'
        IIH_PASSWORD = 'SiGREEN@WvSC2025'
        LOGS_TOPIC = 'ie/d/j/simatic/v1/iih-aggregator-wizard/logs'
        UI_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui'
        UI_INPUT_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui/input'
        UI_OUTPUT_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui/output'
        OPCUA_IP = 'pdm-core-service'
        OPCUA_PORT = 62520

    except:
        print("Warning, using default environment values because reading config json file failed")
        MQTT_USER = os.environ['MQTT_USER']
        MQTT_PASSWORD = os.environ['MQTT_PASSWORD']
        MQTT_IP = os.environ['MQTT_IP']
        MQTT_PORT = int(os.environ['MQTT_PORT'])
        IIH_IP =  None #os.environ['IIH_IP']
        IIH_USER = 'SiGreen.client@wvsc.berlin'
        IIH_PASSWORD = 'SiGREEN@WvSC2025'
        LOGS_TOPIC = 'ie/d/j/simatic/v1/iih-aggregator-wizard/logs'
        UI_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui'
        UI_INPUT_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui/input'
        UI_OUTPUT_TOPIC ='ie/d/j/simatic/v1/iih-aggregator-wizard/ui/output'        
        OPCUA_IP = 'pdm-core-service'
        OPCUA_PORT = 62520


    
class OperationMonitor(MQTTInterface):
    def __init__(self, ip_address,
                 port=1883,
                 username=None, 
                 password=None,
                 op_signal_topic=None,
                 op_signal_data_point_id=None,
                 op_status_map = None,
                 **kwargs):
        super().__init__(ip_address, port=port, username=username, password=password, **kwargs)

        self.op_signal_topic = op_signal_topic
        self.op_signal_data_point_id = op_signal_data_point_id
        self.op_status_map = op_status_map
        
        self.init_sig_value = op_status_map['Init']
        self.run_sig_value  = op_status_map['Running']
        self.end_sig_value = op_status_map['Ended']
        self.interrupt_sig_value = op_status_map['Interrupted']
        self.abort_sig_value = op_status_map['Aborted']
        self.pub_log('Machine Status Map:', self.op_status_map)
        self.register_subscriber(topic=self.op_signal_topic, cb=self.op_signal_cb)               
        self.reset_monitor()
        # self.pub_ui_output({'op_dasboard':  '<br/> <br/>-- Ready for operation --'})

        
    def reset_monitor(self):
        
        self.curr_time = datetime.now(UTC) #.isoformat()  #TODO: synch ntp server?
        
        self.t_op_start = None
        self.t_op_end = None
        self.op_running = False
        self.op_ended = True
        self.num_finished_cycles = 0        
        
        self.op_record = {
                        't_start': None,
                        't_end' : None,
                        'operation duration in minute': 0,
                        #'tot wh': 0,
                        #'periodic_wh_trend': []
                         }
        
    #def record_period_pw(self, tot_act_pw, tot_tarif=None):

    def op_signal_cb(self, msg):
        try:
            op_signal = next((item['val'] for item in msg['records'][0]['vals'] if item['id'] == str(self.op_signal_data_point_id)), None)
            op_signal = int(op_signal)
            self.pub_log('-------- Opertation Signal  !!: ', op_signal, ' type(op_signal): ',type(op_signal), 'datapoint id:', self.op_signal_data_point_id)
        except:
            self.pub_log('⚠️ Unknown OP Signal Received', msg)
            op_signal = None
        if op_signal is not None:
            self.op_status = next((k for k, v in self.op_status_map.items() if v == op_signal), None)
            
            self.pub_log('op_signal:', op_signal, '. Defined init:' , self.init_sig_value, ' Defined run: ', self.init_sig_value, ' Defined interrupt: ', self.interrupt_sig_value)
            self.pub_log('Mapped op_status:', self.op_status)
            
            # assumes either continues or instantanous machine signal by observing if t_start is None
            if op_signal in [self.init_sig_value, self.run_sig_value, self.interrupt_sig_value] and self.t_op_start is None: # Operation Started
                self.t_op_start = datetime.now(UTC)
                self.op_record['t_start'] = self.t_op_start.isoformat()
                self.t_op_end = None
                self.op_running = True
                self.do_at_op_start()
                self.pub_log(   'OP started at: ', self.t_op_start)
                    
            elif op_signal in [self.end_sig_value, self.abort_sig_value] and self.t_op_end is None and self.t_op_start is not None:  # Operation Ended (status 2) or aborted (status 4)
                self.t_op_end = datetime.now(UTC)
                self.pub_log(   '\n OP ended at: ', self.t_op_end)
                self.op_record['t_end'] = self.t_op_end.isoformat()
                self.do_after_op()            
                self.reset_monitor()
            
    def do_after_op(self):
        pass
        
    def do_at_op_start(self):
        pass

    def get_time_interval_splits(self, start, end, x_minutes, format_utc_z=True):
        interval = timedelta(minutes=x_minutes)
        total_seconds = (end - start).total_seconds()
        n = int((total_seconds + interval.total_seconds() - 1) // interval.total_seconds())  # ceil    
        # Generate start times using map and range (no explicit loops)
        starts = list(map(lambda i: start + i * interval, range(n)))
        # Generate end times similarly, clipped at 'end'
        ends = list(map(lambda dt: min(dt + interval, end), starts))
        # Combine results with map and zip, no loops
        if format_utc_z:
            fmt = lambda dt: dt.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
            t_intervals = list(map(lambda s_e: {'t_start': fmt(s_e[0]), 't_end': fmt(s_e[1])}, zip(starts, ends)))
        else:
            t_intervals =  list(map(lambda s_e: {'t_start': s_e[0].isoformat(), 't_end': s_e[1].isoformat()}, zip(starts, ends)))
        return t_intervals

    def get_op_duration(self, curr_time):
        op_dur = (curr_time - self.t_op_start).total_seconds() / 60
        self.op_record['operation duration in minute'] = op_dur
        return op_dur


class ConsumptionMonitor(OperationMonitor):
    def __init__(self, ip_address,
                 port=1883,
                 username=None, 
                 password=None,
                 # energy_asset_name=None,
                 total_act_pw_attr_id=None,
                 comp_air_attr_id = None,
                 total_active_pw_topic=None,
                 total_active_pw_id=None,
                 aggregation_interval_min=None,
                 aggregation_method=None,
                 machine_name= None,
                 op_name=None,
                 op_id=None,
                 log_helper=None,
                 opcua_interface=None,
                 **kwargs):
        
        super().__init__(ip_address, port=port, username=username, password=password, log_helper=log_helper, **kwargs)
        self.total_kwh = 0
        self.curr_op_period_wh = 0  
        self.periodic_wh_trend = []
        self.op_name = op_name
        self.op_id = op_id
        self.log_helper = log_helper

        self.total_act_pw_attr_id = total_act_pw_attr_id
        self.comp_air_attr_id = comp_air_attr_id
        self.pub_log('___comp_air_attr_id',self.comp_air_attr_id, type (self.comp_air_attr_id))
        if self.comp_air_attr_id:
            self.pub_log('comp_air_attr_id is available')
        
        self.iih = IIHAPI(ip_address=IIH_IP, username=IIH_USER, password=IIH_PASSWORD, mqtt_logger=log_helper)

        if not self.iih.check_attr_exists(total_act_pw_attr_id):
            raise ValueError("Attrebute total_act_pw_attr_id does not seem to exist with id: " + self.total_act_pw_attr_id)                    

        if self.comp_air_attr_id:
            if not self.iih.check_attr_exists(comp_air_attr_id):
                raise ValueError("Attrebute comp_air_attr_id does not seem to exist with id: " + self.comp_air_attr_id) 

        self.pub_log('Successfully found IIH Energy asset and attribute')

        self.total_active_pw_topic    = total_active_pw_topic 
        self.total_active_pw_id   = total_active_pw_id 
        self.aggregation_interval_min = aggregation_interval_min
        self.aggregation_method   = aggregation_method

        self.pload = PayloadModel(source_name=self.total_act_pw_attr_id)
        self.publish(self.pload.metadata_topic, payload=json.dumps(self.pload.metadata), qos=0, retain=True)
        self.register_subscriber(topic=self.total_active_pw_topic, cb=self.energy_cb)

        # self.opc_address_tot_energy = opc_address_tot_energy
        # self.opc_address_energy_trend = opc_address_energy_trend
        self.machine_name = machine_name
        if opcua_interface is not None:
            self.opc = opcua_interface
        self.pub_ui_output({'op_dasboard':  '<br/> <br/>-- Ready for operation --'})
        self.pub_log('_____ ConsumptionMonitor Initiated _____')
    
    def energy_cb(self, msg):

        vals = None
        if 'records' in msg and msg['records']:
            vals = msg['records'][0].get('vals', [])
        elif 'vals' in msg:
            vals = msg.get('vals', [])
        tot_active_pw = next((item['val'] for item in vals if item.get('id') == str(self.total_active_pw_id)), None)

        
        if tot_active_pw is not None:
            self.pub_log('Energy topic message received', tot_active_pw)
            self.pub_ui_output({'tot_active_pw': tot_active_pw})
    
            # just to test publications
            time = datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%S.%f')+'0Z'
            self.pload.msg['records'][0]['ts'] = time
            self.pload.msg['records'][0]['vals'][0]['val'] = tot_active_pw
            self.publish(self.pload.msg_topic, json.dumps(self.pload.msg))
            
            if self.op_running:  
                # update op time record
                self.op_duration_minunte = self.get_op_duration(datetime.now(UTC))
                self.total_kwh += (tot_active_pw * (1/3600))/1000 # assumes 1Hz sampling 
                self.curr_op_period_wh += (tot_active_pw * (1/3600)) # assumes 1Hz sampling (
                if self.period_reached(self.op_duration_minunte):
                    self.periodic_wh_trend.append(round(self.curr_op_period_wh, 3)) 
                    self.curr_op_period_wh = 0 
                debug_msg = '\n'.join([
                        f" Work order ID:            {self.work_order_id}",
                        f" Operation name:           {self.op_name}",
                        f" Operation status:         {self.op_status}",
                        f" Machine name:             {self.machine_name}",
                        f" Start time:               {self.t_op_start}",
                        f" End time:                 {self.t_op_end}",
                        f" Duration:                 {self.op_duration_minunte} minutes",
                        f" Finished intervals:       {self.num_finished_cycles} x {self.aggregation_interval_min} minutes",
                        f" Aggregation method:       {self.aggregation_method}",
                        f" Total consumed power:     {self.total_kwh} kWh",
                ])
                print(debug_msg)
                self.pub_ui_output({'op_dasboard':  f"<pre>{debug_msg}</pre>"})
            
    def period_reached(self, op_dur_min):
        #self.pub_log('_________', self.num_finished_cycles)
        if op_dur_min // (self.aggregation_interval_min * (self.num_finished_cycles + 1)) > 0:
            self.num_finished_cycles += 1
            return True
        else:
            return False
    def do_at_op_start(self):
        self.opc.connect()
        self.opc.write_to(node=self.opc.OperationState, value=1)
        self.opc.reset_consumption_nodes()

        self.work_order_id_node = self.opc.get_node_by_name(self.opc.OpcenterInterface,'WorkOrderID')
        self.work_order_id = self.work_order_id_node.get_value()
        self.op_name_node = self.opc.get_node_by_name(self.opc.OpcenterInterface,'OperationName')
        self.op_name = self.op_name_node.get_value()
        self.op_id_node = self.opc.get_node_by_name(self.opc.OpcenterInterface,'OperationID')
        self.op_id= self.op_id_node.get_value()
        
        
    def do_after_op(self, op_status=None):
        self.op_record.update({'total_kwh': self.total_kwh})
        self.periodic_wh_trend.append(self.curr_op_period_wh) # adding the last chunk that had not reached period
        self.op_record.update({'periodic_wh_trend': self.periodic_wh_trend})

        #### retrive IIH records of energy between t_op_start and t_op_end
        ## get chunks time interval stamps
        self.pub_log('Calculating time intervals series')
        t_intervals = self.get_time_interval_splits(self.t_op_start, self.t_op_end, x_minutes=self.aggregation_interval_min)
        self.pub_log('Calculating consumption electricity')
        energy_trend_wh = self.calculate_consumption_trend(self.total_act_pw_attr_id, t_intervals, weight=1/60)
        self.pub_log('Finished calculating Electricity energy trend')
        
        if self.comp_air_attr_id:
            self.pub_log('Calculating consumption compressed air')
            # comp_air_series = self.iih.get_attr_timeseries(self.comp_air_attr_id, self.t_op_start, self.t_op_end)
            comp_air_trend_m3 = self.calculate_consumption_trend(self.comp_air_attr_id, t_intervals, weight=60)
            self.pub_log('Finished calculating Compressed air Consumption information')
            tot_consumed_comp_air = sum(comp_air_trend_m3)
        else:
            tot_consumed_comp_air = None
            
        energy_trend_kwh = list(map(lambda x: round(x / 1000, 5), energy_trend_wh))
        self.pub_log('Calculating total consumption of the operation')
        tot_consumed_energy_sum_trend = sum(energy_trend_kwh)

        self.pub_log('Publishing operation dashboard results')
        debug_msg = '\n'.join([
                    f" Work order ID:            {self.work_order_id}",
                    f" Operation name:           {self.op_name}",
                    f" Operation status:         {self.op_status}",                    
                    f" Machine name:             {self.machine_name}",
                    f" Start time:               {self.t_op_start}",
                    f" End time:                 {self.t_op_end}",
                    f" Duration:                 {self.op_duration_minunte} minutes",
                    f" Finished intervals:       {self.num_finished_cycles} x {self.aggregation_interval_min} minutes",
                    f" Aggregation method:       {self.aggregation_method}",
                    f" Total consumed power:     {tot_consumed_energy_sum_trend} kWh",
                    #f" Total consumed air:       {tot_consumed_comp_air} m3",
                   # f" Sum of trend:             {tot_consumed_energy_sum_trend} kWh",
                    f" Periodic trend:           {str(energy_trend_kwh[:5])[:-1]}...",
        ])
        self.pub_ui_output({'op_dasboard':  f"<pre>{debug_msg}</pre>"})

        # self.opc = OpcenterInterface(machine_name="Trumpf-LASMA-1" , ip_address=OPCUA_IP, port=OPCUA_PORT, mqtt_logger=self.log_helper)
        self.opc.connect()
        self.opc.write_to(node=self.opc.cycle_node, value=self.aggregation_interval_min)
        self.opc.write_to(node=self.opc.ActualStartTime, value=self.t_op_start)
        self.opc.write_to(node=self.opc.ActualEndTime, value=self.t_op_end)

        self.pub_log('Updating OPCUA model for energy trend')
        self.opc.write_to(node=self.opc.EnergyCounterCurrent, value=tot_consumed_energy_sum_trend)  
        self.opc.write_to(node=self.opc.EnergyUsedTotal, value=tot_consumed_energy_sum_trend)  

        if self.comp_air_attr_id:
            self.pub_log('Updating OPCUA model for compressed air')
            self.opc.write_to(node=self.opc.CompAirUsedTotal, value=tot_consumed_comp_air)  
        

        self.pub_log('Updating OPCUA model for total consumption of operation')
        self.opc.write_to(node=self.opc.EnergyCounterHistory, value=energy_trend_kwh)
        self.opc.write_to(node=self.opc.EnergyUsedArray, value=energy_trend_kwh)

        
        self.opc.write_to(node=self.opc.OperationState, value=2)
        self.opc.write_to(node=self.opc.LastAggregationrunTimepoint, value=datetime.now(UTC))
        self.pub_log('________ Updating OPCUA finished :: Operation ended ________')

        self.op_record['periodic_wh_trend'] = []
        self.op_duration_minunte = 0
        self.total_kwh = 0

    def publish_op_energy_results(self, tot_cons_energy, energy_trend_kwh):
        t = datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%S.%f')+'0Z'
        self.pload.msg['records'][0]['ts'] = t

        for i, e_record in enumerate(energy_trend_kwh):
            self.pload.msg['seq'] = i 
            self.pload.msg['records'][0]['rseq'] = i 
            self.pload.msg['records'][0]['vals'][0]['val'] = tot_cons_energy
            self.pload.msg['records'][0]['vals'][1]['val'] = e_record
            self.publish(self.pload.msg_topic, json.dumps(self.pload.msg))
            time.sleep(0.005)

        
        
    def calculate_consumption_trend(self, attr_anchor, time_intervals, weight=1/60):
        
        # assumes the asset has records of consumption rate (each entry is watt (N.m.s/s), or cubic meters /sec)
        # for watt = Xs =N.m.s so X is N.m
        # 
        # it returns a list with each entry being the consumed 
        
        
        consumed_wh_trend = []
        for interval in time_intervals:
            try:
                data_Xs = self.iih.get_attr_timeseries(attr_anchor, interval['t_start'], interval['t_end'])
                avg_X = self.iih.average_values(data_Xs) * self.aggregation_interval_min * weight   # convert watt to watt hour
                consumed_wh_trend.append(round(avg_X, 3))
            except:
                self.pub_log("⚠️Problem with calculating interval's mean power for interval:", interval, "with ", len(data_Xs), " datapoints")
                self.log_helper.pub_log(traceback.format_exc().replace("\n", "<br/>"))
                raise ValueError("Problem with calculating interval")                    
        return consumed_wh_trend




            
class AggregatorWizard(MQTTInterface):
    def __init__(self, ip_address,
                       port=1883,
                       username=None, 
                       password=None,
                       ui_topic=None,
                       log_topic=None,
                       log_helper=None,
                       **kwargs):
        
        super().__init__(ip_address, port=port, username=username, password=password, ui_topic=ui_topic, 
                         log_topic=log_topic, 
                         log_helper=log_helper,
                         **kwargs)

        self.pub_ui_output({'op_dasboard':  '<br/> <br/> STARTING ⌛'})

        self.ip_address_= ip_address
        self.port_=port
        self.username_=username
        self.password_=password
        self.log_topic = log_topic
        self.log_helper = log_helper
        self.ui_topic = ui_topic
        self.op_status_list = ['Init', 'Running', 'Ended', 'Interrupted', 'Aborted']
        self.op_status_map = dict()
        
        if os.path.exists("./ui_config/init_values.json"):
            with open("./ui_config/init_values.json", "r") as f:
                self.ui_inputs = json.load(f)   # load JSON into dict
            self.ui_inputs.pop('update_start_monitor', None)  # in case it's restarting from an error, it should wait for the key to be pressed
                                                              # also since the last version was save it should not automatically start again (ow loops)
            self.pub_log("Loaded config:")
            self.pub_ui_output({'init_values': self.ui_inputs})
        else:
            data = {}   # fallback if file doesn’t exist
            self.pub_log("File not found, using empty dict")
    
        
        self.pub_ui_output({'op_dasboard':  '<br/> <br/>-- Waiting to start aggregator --'})
        self.obj_name = datetime.now(UTC)
        self.register_subscriber(self.ui_topic +'/input', self.ui_command)  # ovverrides the previous input subscriptiontrue'
        try:
            self.opcua = OpcenterInterface(ip_address=OPCUA_IP, port=OPCUA_PORT, mqtt_logger=log_helper)
            self.pub_log('reseting ui status')
            self.pub_ui_output({'reset_ui': 'true'})
            
            self.pub_log('Searching for available machines in OPCUA Server ⌛')
            self.machins_name_list = self.opcua.get_machines_names()
        except Exception as e:
            log_helper.pub_log(traceback.format_exc().replace("\n", "<br/>"))

        
        self.pub_log('Received machine names list from OPCUA',self.machins_name_list )
        
        # time.sleep(10000)
        # self.publish(self.log_topic + '/short', '~~~~~ RESTARTING ~~~~~', retain=True)

        
        # TODO: wait mqtt
        # TODO: remove MQTT prompt 
        
        self.start_aggregators()
        
        
    def ui_command(self, msg):
        self.ui_input_cb(msg)
        if 'update_start_monitor' in msg.keys() and hasattr(self, 'consumption_monitor'):  # also makes sure waiting messages are depleated not to cause deadlock
            self.pub_log('____UI CMD____:', msg)
            self.pub_ui_output({'op_dasboard':  ' '})
            self.consumption_monitor.clean_disconnect()
            self.consumption_monitor.disconnect()
            self.consumption_monitor.loop_stop()
            del self.consumption_monitor
            self.pub_log('🧹Cleaned former aggregator Wizard object ___', self.obj_name )
            if msg['update_start_monitor']:
                self.pub_log('____UI CMD to UPDATE and start monitor ____:', msg)
                self.pub_ui_output({'reset_ui': 'true'})
                self.pub_ui_output({'op_dasboard':  '<br/> <br/> RESTARTING ⌛ '})
                
                self.start_aggregators()
                
        
    def start_aggregators(self):
    
        self.pub_log('___Initiating ConsumptionMonitor ⌛ ____')
        # self.ui_inputs.pop('update_start_monitor', None)
        self.pub_ui_output({'op_dasboard':  '<br/> <br/> Initializing ⌛ '})

        self.aggregation_method       = self.wait_for_ui_input('aggregation_method')
        self.aggregation_interval_min = self.wait_for_ui_input('aggregation_interval_min')
        self.pub_ui_output({'machine_dropdown': self.machins_name_list})
        self.total_act_pw_attr_id     = self.wait_for_ui_input('total_act_pw_attr_id')
        self.total_active_pw_topic    = self.wait_for_ui_input('total_active_pw_topic') 
        self.total_active_pw_id       = self.wait_for_ui_input('total_active_pw_id') 
        self.op_signal_topic          = self.wait_for_ui_input('op_data_source_topic')
        self.op_signal_data_point_id  = self.wait_for_ui_input('op_sig_data_point_topic_id')
        self.machine_name             = self.wait_for_ui_input('machine_name')
        self.comp_air_attr_id         = self.wait_for_ui_input('comp_air_attr_id', timeout_seconds=5)
        
        for status in self.op_status_list:
            self.op_status_map.update({status: int(self.wait_for_ui_input(status))})
            
        self.opcua.prepare_upcenter_machine_nodes(self.machine_name)
        self.op_name   = self.opcua.op_name
        self.op_id     = self.opcua.op_id
        self.wait_for_ui_input('update_start_monitor')

        # saving last entery
        with open("./ui_config/init_values.json", "w") as f:
            json.dump(self.ui_inputs, f, indent=4)  
        
        self.consumption_monitor = ConsumptionMonitor(
                                            ip_address=self.ip_address_,
                                            port=self.port_,
                                            username=self.username_,
                                            password=self.password_,
                                            log_topic=self.log_topic,
                                            log_helper=self.log_helper,
                                            opcua_interface= self.opcua,
                                            ui_topic=self.ui_topic,
                                            aggregation_method=self.aggregation_method,
                                            aggregation_interval_min = self.aggregation_interval_min,
                                            total_act_pw_attr_id = self.total_act_pw_attr_id,
                                            comp_air_attr_id = self.comp_air_attr_id,
                                            total_active_pw_topic  = self.total_active_pw_topic,
                                            total_active_pw_id   = self.total_active_pw_id,
                                            op_signal_topic      = self.op_signal_topic,
                                            op_signal_data_point_id= self.op_signal_data_point_id,
                                            op_status_map =self.op_status_map,
                                            machine_name= self.machine_name,
                                            op_name=self.op_name,
                                            op_id = self.op_id,
                                            start_loop=False,
                                            client_name='Consumption Monitor'
                                           )

        # monitor 2
        # monitor 3

        self.consumption_monitor.pub_log('Published Meta data')


            
    def __del__(self):
        if hasattr(self, 'consumption_monitor'):
            self.consumption_monitor.disconnect()
            self.consumption_monitor.loop_stop()
            del self.consumption_monitor        


log_helper = MQTTInterface(ip_address=MQTT_IP, port=MQTT_PORT, username=MQTT_USER, 
                           password=MQTT_PASSWORD, start_loop=True,
                           # ui_topic=UI_TOPIC,
                           log_topic=LOGS_TOPIC, client_name='Logger')


# opcua = OPCUAInterface(ip_address=OPCUA_IP, port=OPCUA_PORT, mqtt_logger=log_helper)
# iso_now = datetime.now(UTC)
# opcua.write_to(node_id='ns=8;i=6183', value=iso_now)
# time.sleep(2222)



import subprocess
import select
import sys
import time
# Run iperf3 client continuously (-t 0)
cmd = ["iperf3",
       "-c",
       "10.19.1.91",
       "-p", "5202",
       "-t", "0",
       "-b", "1000mb",
       "-R"
      ]  # infinite duration

proc = subprocess.Popen(
    cmd,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
    bufsize=1
)

# print("Started iperf client...")

# while True:
#     # select waits for up to 0.1 seconds for new data
#     rlist, _, _ = select.select([proc.stdout], [], [], 1)

#     if rlist:  # data available
#         line = proc.stdout.readline().strip()
#         if line:
#             print("NEW:", line)

#     # do other work here
#     print("... doing other stuff ...")
#     time.sleep(0.3)

# print("DONE_______________________")



# server_ip = "10.19.1.162"
# port = 5202
# client = iperf3.Client()
# client.server_hostname = server_ip
# client.port = port
# client.duration = 0   # important! don't block too long
# client.json_output = True

# while True:
#     print("\nRunning iperf3 client test...")


#     result = client.run()

#     if result.error:
#         print("Client Error:", result.error)
#     else:
#         print('-----------------', result)
#         # print(f"Upload speed:   {result.sent_Mbps:.2f} Mbps")
#         # print(f"Download speed: {result.received_Mbps:.2f} Mbps")

#     # 🧠 Your other logic goes here
#     print("Doing other main program work...")

#     # 💡 Adjust sleep so loop doesn’t hammer CPU
#     time.sleep(3)




##### server
# server = iperf3.Server()
# server.port = 5202
# server.verbose = True

# print("iperf3 server starting on port:", server.port)

# while True:
#     result = server.run()  # BLOCKS until a client finishes
#     if result.error:
#         print("Error:", result.error)
#     else:
#         print("Received Mbps:", result.received_Mbps)
#     time.sleep(0.1)  # optional




# import subprocess
# import select

# proc = subprocess.Popen(
#     ["iperf3", "-s", "-p", "5202", "-V"],  # verbose server
#     stdout=subprocess.PIPE,
#     stderr=subprocess.STDOUT,
#     text=True,
#     bufsize=1
# )

# def callback(line):
#     print("NEW OUTPUT:", line)

# while True:
#     ready, _, _ = select.select([proc.stdout], [], [], 0.1)
#     if ready:
#         line = proc.stdout.readline().strip()
#         if line:
#             callback(line)



            


while True:
    try:
        if 'agwiz' in locals():
            for topic in agwiz.subscribed_topics:
                 agwiz.unsubscribe(topic)
            agwiz.disconnect()
            agwiz.loop_stop()
            agwiz.clean_disconnect()
            del agwiz
            log_helper.pub_log(' Closed aggregation app object 🧹')
        time.sleep(1)
        log_helper.pub_log('____ Initializing AGG wizard  ____')
        agwiz = AggregatorWizard(ip_address=MQTT_IP, port=MQTT_PORT, username=MQTT_USER, password=MQTT_PASSWORD, log_topic=LOGS_TOPIC,
                                 ui_input_topic=UI_INPUT_TOPIC,
                                 ui_topic=UI_TOPIC,
                                 start_loop=True,
                                 log_helper=log_helper,  # is it really using it?
                                 client_name='Aggregation Wizard'
                                )
        agwiz.consumption_monitor.loop_forever()
        agwiz.clean_disconnect()
        del agwiz

    except Exception as e:
        print('<____________________ RESTARTING APP ____________________')
        log_helper.publish(LOGS_TOPIC + '/short', ' [ERROR], please check Logs. ⚠️', retain=True)
        log_helper.pub_log( traceback.format_exc().replace("\n", "<br/>"))
        print(traceback.format_exc())
        log_helper.pub_log('<br/>⚠️______________________________ RESTARTING APP ______________________________⚠️<br/>')
        if 'agwiz' in locals():
            agwiz.clean_disconnect()
            del agwiz
            time.sleep(1)
            #agwiz = None

    time.sleep(1)




