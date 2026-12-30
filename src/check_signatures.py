"""
Cek signature method transfer & add participant di JobContext.
Jalankan di SERVER.
"""

import inspect


def main():
    from livekit.agents import JobContext

    print("=" * 70)
    print("transfer_sip_participant")
    print("=" * 70)
    method = getattr(JobContext, "transfer_sip_participant", None)
    if method:
        try:
            print(inspect.signature(method))
            doc = inspect.getdoc(method)
            if doc:
                print("\nDocstring:")
                print(doc)
        except Exception as e:
            print(f"Signature error: {e}")
    else:
        print("NOT FOUND")

    print("\n" + "=" * 70)
    print("add_sip_participant")
    print("=" * 70)
    method2 = getattr(JobContext, "add_sip_participant", None)
    if method2:
        try:
            print(inspect.signature(method2))
            doc = inspect.getdoc(method2)
            if doc:
                print("\nDocstring:")
                print(doc)
        except Exception as e:
            print(f"Signature error: {e}")
    else:
        print("NOT FOUND")

    print("\n" + "=" * 70)
    print("TransferSIPParticipantRequest fields")
    print("=" * 70)
    from livekit import api
    req = api.TransferSIPParticipantRequest
    print("DESCRIPTOR fields:")
    for field in req.DESCRIPTOR.fields:
        print(f"  {field.name}: {field.message_type.full_name if field.message_type else field.type}")

    print("\n" + "=" * 70)
    print("CreateSIPParticipantRequest fields")
    print("=" * 70)
    req2 = api.CreateSIPParticipantRequest
    for field in req2.DESCRIPTOR.fields:
        print(f"  {field.name}: {field.message_type.full_name if field.message_type else field.type}")


if __name__ == "__main__":
    main()
