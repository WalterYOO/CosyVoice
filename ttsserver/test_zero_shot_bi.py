import asyncio
import websockets
import json
import time
import sys

async def test_zero_shot_bi():
    uri = "ws://localhost:8000/ws/tts/zero_shot_bi"
    
    try:
        async with websockets.connect(uri) as websocket:
            print(f"已连接到 {uri}")
            
            # 1. 测试心跳功能
            print("\n测试心跳功能...")
            await websocket.send(json.dumps({"type": "ping"}))
            pong_response = await websocket.recv()
            print(f"心跳响应: {pong_response}")
            
            # 2. 测试获取说话人列表
            print("\n测试获取说话人列表...")
            await websocket.send(json.dumps({"type": "list_spks"}))
            spks_response = await websocket.recv()
            print(f"说话人列表响应: {spks_response}")
            
            # 3. 测试配置更新
            print("\n测试配置更新...")
            await websocket.send(json.dumps({
                "type": "config",
                "spk_id": "cheng",
                "text_frontend": True
            }))
            config_response = await websocket.recv()
            print(f"配置更新响应: {config_response}")
            
            # 4. 测试流式文本输入
            print("\n测试流式文本输入...")
            # 模拟分块发送文本
            text_chunks = "**师说**\n\n韩愈\n\n古之学者必有师。师者，所以传道受业解惑也。人非生而知之者，孰能无惑？惑而不从师，其为惑也，终不解矣。生乎吾前，其闻道也固先乎吾，吾从而师之；生乎吾后，其闻道也亦先乎吾，吾从而师之。吾师道也，夫庸知其年之先后生于吾乎？是故无贵无贱，无长无少，道之所存，师之所存也。\n\n嗟乎！师道之不传也久矣！欲人之无惑也难矣！古之圣人，其出人也远矣，犹且从师而问焉；今之众人，其下圣人也亦远矣，而耻学于师。是故圣益圣，愚益愚。圣人之所以为圣，愚人之所以为愚，其皆出于此乎？\n\n爱其子，择师而教之；于其身也，则耻师焉，惑矣！彼童子之师，授之书而习其句读者，非吾所谓传其道解其惑者也。句读之不知，惑之不解，或师焉，或不焉，小学而大遗，吾未见其明也。\n\n巫医乐师百工之人，不耻相师。士大夫之族，曰师曰弟子云者，则群聚而笑之。问之，则曰：“彼与彼年相若也，道相似也，位卑则足羞，官盛则近谀。”呜呼！师道之不复，可知矣！巫医乐师百工之人，君子不齿，今其智乃反不能及，其可怪也欤！\n\n圣人无常师。孔子师郯子、苌弘、师襄、老聃。郯子之徒，其贤不及孔子。孔子曰：“三人行，则必有我师。”是故弟子不必不如师，师不必贤于弟子，闻道有先后，术业有专攻，如是而已。\n\n李氏子蟠，年十七，好古文，六艺经传皆通习之，不拘于时，学于余。余嘉其能行古道，作《师说》以贻之。"
            
            for i, chunk in enumerate(text_chunks):
                print(f"发送文本块 {i+1}: {chunk}")
                await websocket.send(json.dumps({"type": "text", "text": chunk}))
                # 短暂延迟，模拟实时输入
                await asyncio.sleep(0.01)
                
                # 接收可能的音频数据（这里不处理音频，只检查是否有响应）
                try:
                    response = await asyncio.wait_for(websocket.recv(), timeout=0.1)
                    if isinstance(response, str):
                        print(f"接收到文本响应: {response}")
                    else:
                        print(f"接收到音频数据，长度: {len(response)} 字节")
                except asyncio.TimeoutError:
                    # 超时表示没有立即的响应，继续发送下一个文本块
                    pass
            
            # 5. 发送结束标记
            print("\n发送结束标记...")
            await websocket.send(json.dumps({"type": "end"}))
            
            # 6. 等待合成完成通知
            print("\n等待合成完成通知...")
            while True:
                try:
                    response = await asyncio.wait_for(websocket.recv(), timeout=5)
                    if isinstance(response, str):
                        print(f"接收到文本响应: {response}")
                        if response == "synth_complete":
                            print("合成完成！")
                            break
                    else:
                        print(f"接收到音频数据，长度: {len(response)} 字节")
                except asyncio.TimeoutError:
                    print("等待超时，可能合成已完成")
                    break
            
            print("\n测试完成！")
            
    except Exception as e:
        print(f"测试过程中发生错误: {e}")

if __name__ == "__main__":
    print("开始测试 /ws/tts/zero_shot_bi 接口...")
    asyncio.run(test_zero_shot_bi())