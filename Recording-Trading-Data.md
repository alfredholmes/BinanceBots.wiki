### Introduction

In this Wiki page we look at using the Binance Bots framework to save Limit OrderBook (LOB) data. The framework listens to the WebSocket streams for both the orderbook and the trades and so with this we can infer aggregated trading data; namely when limit orders are placed, cancelled and matched with market orders.

### Interfacing with the Binance Bot Framework

We'll create a file in `examples` called `save_lob_data_tutorial.py` and we'll need to import `asyncio` to call the asynchronous functions, the `OrderBookManager` class as well as the python `csv` module to save the data. We'll also define a global variable `FILE` which will be the location at which we save the data.

```python
import asyncio
from binancebots.orderbooks import OrderBookManager
import csv

FILE = `path_to_file.csv`
```

next we'll define the main function and get it to run when the script is executed

```python
async def main():
    pass

if __name__=='__main__':
    asyncio.run(main())
```

We can now start to build the script. In the main function we'll create an instance of the `OrderBookManager` class and connect to the websocket api. Passing `True` to the `connect` functions makes the OrderBookManager listen to the tradestreams as well as the orderbooks updates. This can give more up to date information because the order books streams only update every 100ms where as the trades update in real time. In this example we are only focusing on bitcoin, but the script will work with multiple orderbook subscriptions to any trading pair.

```python
async def main():
    manager = OrderBookManager()
	

    await manager.connect(True)
    await manager.subscribe_to_book('btcusdt')
 
```

To start processing the data we first need to access it. This can be achieved by taking items from the `trade_q` queue object in the `OrderBookManager`. We do this as follows:

```python
while True:
    symbol, orderbook_update, trades, ask_modifyer, bid_modifyer = await manager.trade_q.get()
    manager.trade_q.task_done()
```

### Available Data

New items get pushed to the `trade_q` queue whenever there is an orderbook update (every 100ms). Each item of the `trade_q` is a 5 tuple which contains:
* `symbol` - The symbol of the trading pair, eg 'btcusdt'
* `orderbook_update` - The message sent in the orderbook update stream. In the future revisions of the API this will likely be processed into a nicer datatype. 
* `trades` - A list of all the trades that have happened since the last orderbook update
* ask_modifyer - the expected update to the ask side of the orderbook calculated from the trades
* bid_modifyer - the expected update to the bid side of the orderbook calculated from the trades

From these we calculate the difference between the calculated update and the actual update and store this in a `dict` of the form
`ask_difference[price] = ask_modifyer[price] - update_volumes[price]`. We then interpret this object as follows: if the price is negative then this indicated that more liquidity has been added to the exchange and hence a limit order has been placed. If the difference is 0 then everything is balanced and hence there were no new limit orders. If the difference is positive then liquidity has been removed without a trade and so the limit order has been cancelled.

### Implementation

The above can be implemented in the following way
```python
    while True:
        symbol, orderbook_update, trades, ask_modifyer, bid_modifyer = await manager.trade_q.get()
        #orderbook updates
        #assume all orders take place at the start of the interval - updates to the orderbook should happen before matched to market orders
        order_time = int(orderbook_update['E']) - 100 #(100ms update interval)
        #get all the releavant prices
		
        ask_difference = dict(ask_modifyer)

        for update in orderbook_update['a']:
            price = float(update[0])
            volume = float(update[1])
            if price in ask_modifyer:
                ask_difference[price] = ask_modifyer[price] - volume	
            else:
                ask_difference[price] = -volume

            bid_difference = dict(bid_modifyer)

            for update in orderbook_update['b']:
                price = float(update[0])
                volume = float(update[1])
                if price in bid_modifyer:
                        bid_difference[price] = bid_modifyer[price] - volume
                else:
                        bid_difference[price] = -volume

            #deal with market trades
            for price, volume in ask_difference.items():
                if volume > 0: #positive volume implies cancellations
                    orders.append([symbol, 'LIMIT_SELL_CANCEL', order_time, price, volume])
                elif volume < 0: #negative
                    orders.append([symbol, 'LIMIT_SELL', order_time, price, -volume])
                #0 implies no limit order placed

            for price, volume in bid_difference.items():
                if volume > 0:
                    orders.append([symbol, 'LIMIT_BUY_CANCEL', order_time, price, volume])
                elif volume < 0:
                    orders.append([symbol, 'LIMIT_BUY', order_time, price, -volume])
	    #handle market trades		
            for trade in trades:
                if trade[2]:
		    orders.append([symbol, 'MARKET_SELL', trade[0], trade[3], trade[4]])
		else:
		    orders.append([symbol, 'MARKET_BUY', trade[0], trade[3], trade[4]])
			
            if len(orders) > 1000:
                print('Unsaved orders of length 1000, saving...')
		#print(orders)
                with open(FILE, 'a') as csvfile:
                    writer = csv.writer(csvfile)
                for order in orders:
                    writer.writerow(order)
                print('Done')
                print('Unprocessed orders in queue: ', manager.trade_q.qsize())
					
	        orders = []
		
            manager.trade_q.task_done()
```