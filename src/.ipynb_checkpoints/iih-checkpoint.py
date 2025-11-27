import requests
from statistics import mean

class IIHAPI(object):
    def __init__(self, ip_address, username, password, mqtt_logger=None):

        self.username = username
        self.password = password
        self.token = None
        self.cookies = None
        self.client_name = 'IIH API'
        self.mqtt_logger = mqtt_logger
        if self.mqtt_logger is not None:
            #self.logger = mqtt_logger
            self.log('Using External Logger')
            
        if ip_address is None: # fron inside IED
            self.base_url = 'http://edgeappdataservice:4203'
        else:
            self.ip = ip_address
            self.base_url = 'https://' + self.ip 
            self.update_token()    
        self.headers = {"accept": "application/json"}
        self.log('________ Initiate IIH API ________')
        
    def update_token(self):
        url = self.base_url + '/device/edge/api/v2/login/direct'
        payload = {"username": self.username, "password": self.password}
        response = requests.post(url, json=payload, verify=False).json()
        self.token = response['accessToken']
        self.cookies = {"authToken": self.token}
        return self.token
        
    def log(self,  *args):
        print_items = '[{}]: '.format(self.client_name) + ' '.join(str(arg) for arg in args)
        if self.mqtt_logger is not None:
            self.mqtt_logger.pub_log(print_items)
        else:
            print(print_items)
        
    def get_all_assets(self):
        url = self.base_url + "/DataService/anchor/v1/assets?expanded=true&selectors=+$anchor,+$attributes,+$name&offset=0&take=100"
        response = requests.get(url, cookies=self.cookies, verify=False).json()
        return response

    def check_attr_exists(self, anchor):
        url = self.base_url + "/DataService/anchor/v1/attributes/" + anchor
        response = requests.get(url, cookies=self.cookies, verify=False).json()
        if isinstance(response, float):
            return True
        elif 'errors' in response.keys():
            self.log(response['errors'][0]['detail'])
            return False
        else:
            return True
        
        
    def get_all_asset_attributes(self, asset_anchor):
        url = self.base_url + "/DataService/anchor/v1/assets/" + asset_anchor + '/attributes'
        response = requests.get(url, cookies=self.cookies, verify=False).json()
        return response
        
    def get_asset_anchor(self, name):
        assets= self.get_all_assets()
        for asset in assets:
            if asset['$name'] == name:
                self.log('Found Asset')
                return asset['$anchor']
        self.log('No Asset Found with name:', name)
        raise ValueError("Asset not found")
        return None
      
    def get_attr_anchor(self, asset_name, attr_name):
        asset_anchor = self.get_asset_anchor(asset_name)
        attributes = self.get_all_asset_attributes(asset_anchor)

        for attr in attributes:
            if attr['$name'] == attr_name:
                self.log('Found Attribute')
                return attr['$anchor']
        raise ValueError("Attribute not found")
        #self.print('no attribute found for: ', attr_name)
        return None
    def get_attr_timeseries(self, att_anchor, from_, to_):
        url = self.base_url + '/DataService/Data/'+ att_anchor
        params = {
            'from': from_,
            'to': to_,
            'limit': 9999999,
            'order': 'Ascending',
            'excludeBadQuality': 'true'
        }
        
        response = requests.get(url, cookies=self.cookies, params=params, verify=False).json()
        self.log('Received Timeserries data')
        return response['data'][0]['values']

    def sum_values_per_interval(self, data, interval_min):
        X = interval_min  # minutes
        parse_time = lambda ts: datetime.strptime(ts[:26], "%Y-%m-%dT%H:%M:%S.%f")
        start_time = parse_time(data[0]['timestamp'])
        # Get bin index for each point
        to_bin = lambda d: (int((parse_time(d['timestamp']) - start_time).total_seconds() // (X * 60)), d['value'])
        # Sort and group
        grouped = groupby(sorted(map(to_bin, data), key=itemgetter(0)), key=itemgetter(0))
        # Reduce each group to a sum (pure functional, no for/while)
        sum_group = lambda g: reduce(lambda acc, x: acc + x[1], g, 0)
        # Final result
        result = list(map(sum_group, map(itemgetter(1), grouped)))
        return result

    def delta_values_per_interval(self, data, interval_min):
        X = interval_min  # interval in minutes
        # Helper to convert timestamps
        parse = lambda ts: datetime.strptime(ts[:26], "%Y-%m-%dT%H:%M:%S.%f")
        start = parse(data[0]['timestamp'])
        # Bin each point by X-minute interval
        to_bin = lambda d: (int((parse(d['timestamp']) - start).total_seconds() // (X * 60)), d)
        # Sort by bin
        grouped = groupby(sorted(map(to_bin, data), key=itemgetter(0)), key=itemgetter(0))
        # Difference: last - first in each bin
        get_diff = lambda g: list(g)[-1]['value'] - list(g)[0]['value']
        # Final result
        diff_list = list(map(get_diff, map(lambda grp: list(map(itemgetter(1), grp)), map(itemgetter(1), grouped))))
        return diff_list
        
    def average_values_per_interval(self, data, interval_min):
        X = interval_min  # interval in minutes
        parse = lambda ts: datetime.strptime(ts[:26], "%Y-%m-%dT%H:%M:%S.%f")
        start = parse(data[0]['timestamp'])
        # Assign data points to time bins
        to_bin = lambda d: (int((parse(d['timestamp']) - start).total_seconds() // (X * 60)), d['value'])
        # Group by bin number
        grouped = groupby(sorted(map(to_bin, data), key=itemgetter(0)), key=itemgetter(0))
        # Get average per interval
        avg_list = list(map(lambda g: mean(map(itemgetter(1), g)), map(itemgetter(1), grouped)))
        return avg_list
        
    def average_values(self, data):
        avg = mean(map(lambda d: d['value'], data))
        return avg
        
    def last_minus_first_values(self, data):
        delta = data[-1]['value'] - data[0]['value']
        return delta





        