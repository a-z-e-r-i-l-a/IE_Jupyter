import paho.mqtt.client as mqtt
from collections import deque
import json
import time


class MQTTInterface(mqtt.Client):
    def __init__(self, ip_address, port=1883, username=None, password=None, ui_input_topic=None, ui_output_topic=None, ui_topic=None, start_loop=True, log_topic='ie/logs', log_helper=None, client_name='MQTT Interface', **kwargs):
        super().__init__()
        self.username_pw_set(username, password)
        # self.log_stream = deque(maxlen=40)
        self.cb_topic_pairs = dict()
        self.ui_topic = ui_topic
        self.ui_input_topic = ui_input_topic
        self.ui_output_topic = ui_output_topic
        self.log_topic = log_topic
        self.client_name = client_name
        self.loop_started =False
        self.connect(ip_address, port=port, keepalive=60, bind_address="")
        if start_loop:
            self.loop_start()
            loop_started= True
        if log_helper is not None:
            self.log_helper = log_helper
            self.pub_log('Using External Logger ')
        else:
            self.log_helper = self 

        self.pub_log('Connected to MQTT IP: ', ip_address, ' Port: ',port, '------log_topic:', self.log_topic, ' and ui topic: ', ui_topic)
        self.subscribed_topics = set()
        
        if ui_input_topic is not None:
            self.ui_inputs = dict()
            self.ui_inputs.update({'update_start_monitor': False})
            self.pub_log('subscribed to ui topic: ', self.ui_input_topic)
            self.register_subscriber(self.ui_input_topic, self.ui_input_cb)
            # self.pub_ui_output({'reset_ui': 'true'})


            

    def register_subscriber(self, topic, cb, qos=2):
        self.subscribe(topic, qos=qos)
        self.cb_topic_pairs.update({topic: cb})
        self.subscribed_topics.add(topic)

    def on_message(self, client, userdata, message):
        # print('*********************************', message.topic)
        self.cb_topic_pairs[message.topic](json.loads(message.payload))

    def ui_input_cb(self, msg):
        self.ui_inputs.update(msg)
        # if self.ui_topic is not None:
        self.pub_log('Received UI input:', msg)

    def wait_for_topic(self, input_name, timeout_seconds=float('inf')):
            # TODO
        pass

    def wait_for_ui_input(self, input_name, timeout_seconds=float('inf')):
        self.pub_log('Waiting for input: ', input_name)
        self.publish(self.log_topic + '/short', 'Waiting for input: '+ input_name, retain=True)

        start_time = time.time()
        while input_name not in self.ui_inputs.keys():
            time.sleep(1)
            if time.time() - start_time > timeout_seconds:
                self.pub_log('Timeout reached for availablity of the input.')
                return 
                # break
        # self.pub_log('Waiting step1 finished')
        while self.ui_inputs[input_name] is None or self.ui_inputs[input_name] == "":
            time.sleep(2)
            #print(' waiting for ', input_name, 'value being:', self.ui_inputs[input_name] )
            if time.time() - start_time > timeout_seconds:
                self.pub_log('Timeout reached for validity of the input.')
                break
        # self.pub_log('Waiting step2 finished')   
        self.publish(self.log_topic + '/short', ' ', retain=True)
        return self.ui_inputs[input_name]


    
    def pub_log(self, *args):
        print_items = '[{}]: '.format(self.client_name) + ' '.join(str(arg) for arg in args)
        print(print_items)
        # self.log_stream.append(print_items)
        self.log_helper.publish(self.log_topic, print_items)

    def pub_ui_output(self, output):
        # self.pub_log('Send to UI: ', output)  # commented bc overflows the log
        self.publish(self.ui_topic + '/output', json.dumps(output), retain=False)

    def __del__(self):
        self.clean_disconnect()
        self.pub_log('⚠️Disconnecting and closing mqtt session.' )
        

    def clean_disconnect(self):
        try:
            # Stop the network loop first
            self.loop_stop()  
    
            # Unsubscribe from all topics (optional but safe)
            if hasattr(self, "_callback") and self._callback:
                self.unsubscribe("#")  # Wildcard to clear everything (use with caution)
    
            # Disconnect from the broker
            self.disconnect()
    
            # Close socket manually (if you want to be extra sure)
            if self._sock is not None:
                self._sock.close()
                self._sock = None
    
            # Clear any internal state
            self._userdata = None
            self._callback = {}
            self._topics = {}
            self._topic_filter = {}
    
            self.pub_log("🧹 MQTT client fully cleaned and disconnected.")
    
        except Exception as e:
            self.pub_log(f"⚠️ Error during MQTT cleanup: {e}")


class PayloadModel(object):
    def __init__(self, source_name='Source_X'):

        self.source_name = source_name
        self.metadata_topic = 'ie/m/j/simatic/v1/iih-aggregator-wizard/dp'
        self.msg_topic = 'ie/d/j/simatic/v1/iih-aggregator-wizard/dp/r/{}/1000ms'.format(self.source_name)
        self.metadata =  {
              "applicationName": "IIH Aggregator Wizard",
              "statustopic": "ie/s/j/simatic/v1/iih-aggregator-wizard/status",
              "connections": [
                {
                  "name": "Milling Machine 31",  #// machine name
                  "type": "DMG Mori",       #// machine type
                  "dataPoints": [
                    {
                      "name": "1000ms",
                      "topic": "ie/d/j/simatic/v1/iih-aggregator-wizard/dp/r/{}/1000ms".format(self.source_name),   #// machine name
                      "pubTopic": "ie/d/j/simatic/v1/iih-aggregator-wizard/dp/w/{}".format(self.source_name),      #// machine name
                      "publishType": "timeseries",
                      "dataPointDefinitions": [
                        {
                          "name": "Total Consumed Energy (W.h)",
                          "id": "101",
                          "dataType": "Real",
                          "accessMode": "r",
                          "acquisitionCycleInMs": 1000
                        },
            
                       {
                          "name": "Consumed Energy Trend (W.h)",
                          "id": "102",
                          "dataType": "Real",
                          "accessMode": "r",
                          "acquisitionCycleInMs": 1000
                        }
                      ]
                    }  
                  ]
                }
              ]
            }

        self.msg = {
              "seq": 6285,
              "mdHashVer": 1776109031,
              "records": [
                {
                  "rseq": 6300,
                  "ts": time,
                  "vals": [
                    {
                      "name": "Total Consumed Power (W.h)",
                      "id": "101",
                      "qc": 3,
                      "val": 2323 #tot_active_pw #msg['total active pw'] 
                    },
                    {
                      "name": "Total Consumed trend (W.h)",
                      "id": "102",
                      "qc": 3,
                      "val": 2323 #tot_active_pw #msg['total active pw'] 
                    }
                      ]
                }             
              ]
            }

    # def payload_msg(self):
        
    #     self.msg = {
    #           "seq": 6285,
    #           "mdHashVer": 1776109031,
    #           "records": [
    #             {
    #               "rseq": 6300,
    #               "ts": time,
    #               "vals": [
    #                 {
    #                   "name": "Total Consumed Power (W.h)",
    #                   "id": "100",
    #                   "qc": 3,
    #                   "val": 2323 #tot_active_pw #msg['total active pw'] 
    #                 }
    #               ]
    #             }
    #           ]
    #         }
    #     return self.msg

