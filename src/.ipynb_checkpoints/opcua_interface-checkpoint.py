from opcua import Client, ua


class OPCUAInterface(Client):
    def __init__(self, ip_address, port=62520, username=None, password=None, mqtt_logger=None, **kwargs):
        self.server_url = "opc.tcp://{}:{}/AggregationServer".format(ip_address, str(port))
        super().__init__(self.server_url)
        self.connect()
        self.client_name = 'OPC-UA API'
        self.mqtt_logger = mqtt_logger
        
        if self.mqtt_logger is not None:
            #self.logger = mqtt_logger
            self.log('Using External Logger')
        self.log('________Initiated OPC-UA Interface_______')

    def write_to(self, node=None, node_id=None, value=None):
        # self.log('writing values to node id of: ', node_id)
        if node is None:
            node = self.get_node(node_id)
        
        variant = ua.Variant(value, node.get_data_type_as_variant_type())
        self.log('writing to {}, with node id of {}'.format(node.get_display_name().Text, node.nodeid.to_string()))
        node.set_value(variant)

    def find_node_by_name(self, node, target_browse_name):
        for child in node.get_children():
            if child.get_browse_name().Name == target_browse_name:
                return child
            result = self.find_node_by_name(child, target_browse_name)
            if result:
                return result
        return None
        
    def get_node_by_name(self, node, target_browse_name):
        n = self.find_node_by_name(node, target_browse_name)
        if n is not None:
            self.log('Found opcua node {}, with id of {}'.format(n.get_display_name().Text, n.nodeid.to_string()))
            return n
        else:
            raise ValueError("Node not found: "+ target_browse_name)
            
    def log(self,  *args):
        print_items = '[{}]: '.format(self.client_name) + ' '.join(str(arg) for arg in args)
        if self.mqtt_logger is not None:
            self.mqtt_logger.pub_log(print_items)
        else:
            print(print_items)  
            
    def __del__(self):
        self.disconnect()



class OpcenterInterface(OPCUAInterface):
    def __init__(self, machine_name=None, **kwargs):
        super().__init__(**kwargs)

        self.get_namespace_index = self.get_namespace_index('http://opcenter-interface')
        self.objects = self.get_objects_node()


        if machine_name is not None:
            self.prepare_upcenter_machine_nodes(machine_name)
        

    def prepare_upcenter_machine_nodes(self, machine_name):

        self.log('Preparing opcua server machine nodes for machine: {}'.format(machine_name) )

        # Machine node
        self.machine_node = self.get_node_by_name(self.objects, machine_name)
        self.EnergyCounters = self.get_node_by_name(self.machine_node, 'EnergyCounters')
        self.electricity_node = self.get_node_by_name(self.EnergyCounters, 'Electricity')
        self.EnergyCounterCurrent = self.get_node_by_name(self.electricity_node,'EnergyCounterCurrent')
        self.EnergyCounterHistory = self.get_node_by_name(self.electricity_node,'EnergyCounterHistory')
        
        # Operation nodes
        self.OpcenterInterface = self.get_node_by_name(self.machine_node,'OpcenterInterface')
        self.work_order_id_node = self.get_node_by_name(self.OpcenterInterface,'WorkOrderID')
        self.op_name_node = self.get_node_by_name(self.OpcenterInterface,'OperationName')
        self.op_name= self.op_name_node.get_value()
        self.op_id_node = self.get_node_by_name(self.OpcenterInterface,'OperationID')
        self.op_id= self.op_id_node.get_value()
        self.ActualStartTime = self.get_node_by_name(self.OpcenterInterface,'ActualStartTime')
        self.ActualEndTime = self.get_node_by_name(self.OpcenterInterface,'ActualEndTime')
        self.cycle_node = self.get_node_by_name(self.OpcenterInterface,'Cycle')
        self.default_cycle_value = self.cycle_node.get_value()
        self.LastAggregationrunTimepoint = self.get_node_by_name(self.OpcenterInterface,'LastAggregationrunTimepoint')

        # Consumption nodes
        self.UsedEnergies = self.get_node_by_name(self.machine_node,'UsedEnergies')
        self.Electricity = self.get_node_by_name(self.UsedEnergies,'Electricity')
        self.EnergyUsedTotal = self.get_node_by_name(self.Electricity,'EnergyUsedTotal')
        self.EnergyUsedArray = self.get_node_by_name(self.Electricity,'EnergyUsedArray')

        try:
            self.CompressedAir = self.get_node_by_name(self.UsedEnergies,'CompressedAir')
            self.CompAirUsedTotal = self.get_node_by_name(self.CompressedAir,'EnergyUsedTotal')
            # self.EnergyUsedArray = self.get_node_by_name(self.CompressedAir,'EnergyUsedArray')   # seems absent in 
        except Exception as e:
            self.log('⚠️ CompressedAir OPCUA node not found! ⚠️')


        self.OperationState = self.get_node_by_name(self.machine_node,'OperationState')
        self.log('Machine nodes ready for: {}'.format(machine_name) )
        self.reset_consumption_nodes()

    def get_defaults(self):
        pass
        
    def reset_consumption_nodes(self):
        self.log('reseting nodes')
        self.write_to(node=self.EnergyUsedTotal, value=0)  
        self.write_to(node=self.EnergyUsedArray, value=[])  
        #self.write_to(node=self.op_name_node, value='')  
        #self.write_to(node=self.op_id_node, value='')  
        # self.write_to(node=self.ActualStartTime, value='')  
        # self.write_to(node=self.ActualEndTime, value='')  
        # self.write_to(node=self.LastAggregationrunTimepoint, value='')  
        # self.write_to(node=self.OperationState, value='')  

    def get_machines_names(self):
        n = self.get_node_by_name(self.objects, 'MyMachines')
        machines = []
        for child in n.get_children():
            machines.append(child.get_display_name().Text)
        return machines
        
        print('FinishedOPCEAS SEARCH!!')
    def __del__(self):
        self.disconnect()















        