from .events import InvalidEvent, quantity, required_text


def make_plan(event, store):
    fields = event.fields
    kind = event.kind
    order = None
    if kind == "ORDER_CREATED":
        order_id = required_text(fields, "order_id")
        items = fields.get("items")
        if not isinstance(items, list) or not items or len(items) > 32:
            raise InvalidEvent("An order must contain 1 to 32 items")
        if store.order(order_id):
            raise InvalidEvent(f"Order {order_id} already exists", "ORDER_STATE_ERROR")
        order = {"order_id": order_id, "status": "CREATED", "items": items}
    elif kind == "ORDER_COMPLETED":
        order_id = required_text(fields, "order_id")
        previous = store.order(order_id)
        if previous is None or previous["status"] != "CREATED":
            raise InvalidEvent(f"Order {order_id} is not awaiting completion", "ORDER_STATE_ERROR")
        items = previous["items"]
        order = {"order_id": order_id, "status": "COMPLETED", "items": items}
    elif kind == "PRODUCT_MOVED":
        source = required_text(fields, "from_zone")
        target = required_text(fields, "to_zone")
        if source == target:
            raise InvalidEvent("from_zone and to_zone must differ")
        items = [{**fields, "zone_id": source}, {**fields, "zone_id": target}]
    else:
        items = [fields]

    affected = []
    products = {}
    for item in items:
        product_id = required_text(item, "product_id")
        zone_id = required_text(item, "zone_id")
        key = "counted_quantity" if kind == "INVENTORY_COUNTED" else "quantity"
        amount = quantity(item, key, minimum=0 if kind == "INVENTORY_COUNTED" else 1)
        if product_id not in products:
            products[product_id] = store.product(product_id)
        affected.append((product_id, zone_id, amount))

    for _, _, _, last_event_us in products.values():
        if last_event_us is not None and event.time_us <= last_event_us:
            return None

    changed = {}
    for index, (product_id, zone_id, amount) in enumerate(affected):
        key = (product_id, zone_id)
        if key not in changed:
            changed[key] = list(store.inventory(product_id, zone_id))
        available, reserved, supplier = changed[key]
        if kind == "PRODUCT_RECEIVED":
            available += amount
            supplier = event.supplier
        elif kind == "PRODUCT_SHIPPED":
            available -= amount
        elif kind == "PRODUCT_MOVED":
            available += -amount if index == 0 else amount
        elif kind in ("PRODUCT_RESERVED", "ORDER_CREATED"):
            available -= amount
            reserved += amount
        elif kind == "PRODUCT_RELEASED":
            available += amount
            reserved -= amount
        elif kind == "INVENTORY_COUNTED":
            available = amount
        elif kind == "ORDER_COMPLETED":
            reserved -= amount
        if not 0 <= available <= 2**63 - 1 or not 0 <= reserved <= 2**63 - 1:
            raise InvalidEvent(f"Stock out of range for {product_id}/{zone_id}", "STOCK_ERROR")
        changed[key] = [available, reserved, supplier]

    totals = {product_id: [row[0], row[1]] for product_id, row in products.items()}
    for (product_id, zone_id), (available, reserved, _) in changed.items():
        old_available, old_reserved = products[product_id][2].get(zone_id, (0, 0))
        totals[product_id][0] += available - old_available
        totals[product_id][1] += reserved - old_reserved
    if any(not 0 <= amount <= 2**63 - 1 for row in totals.values() for amount in row):
        raise InvalidEvent("Product total is out of range", "STOCK_ERROR")

    return {
        "zones": [[*key, *row] for key, row in changed.items()],
        "products": [[product_id, *row, event.time_us] for product_id, row in totals.items()],
        "order": order,
    }
