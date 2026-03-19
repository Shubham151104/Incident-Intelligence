import json
from typing import AsyncGenerator

from openai import AsyncOpenAI

from ai.context_assembler import assemble_context, to_prompt_string
from ai.prompts import SYSTEM_PROMPT, IncidentAnalysis


async def stream_analysis(context: dict) -> AsyncGenerator[str, None]:
    """Stream analysis tokens from OpenAI."""
    client = AsyncOpenAI()
    
    # Assemble and convert to prompt string
    assembled = assemble_context(
        context.get("anomaly", {}),
        context.get("causal_chain", []),
        context.get("blast_radius", []),
        context.get("similar_incidents", [])
    )
    prompt_string = to_prompt_string(assembled)
    
    # Stream from OpenAI
    response = await client.chat.completions.create(
        model="gpt-4o",
        stream=True,
        temperature=0,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": prompt_string}
        ]
    )
    
    async for chunk in response:
        if chunk.choices and chunk.choices[0].delta.content:
            yield chunk.choices[0].delta.content


async def get_analysis(context: dict, retry: bool = True) -> IncidentAnalysis:
    """Get complete analysis from OpenAI with validation."""
    client = AsyncOpenAI()
    
    # Assemble and convert to prompt string
    assembled = assemble_context(
        context.get("anomaly", {}),
        context.get("causal_chain", []),
        context.get("blast_radius", []),
        context.get("similar_incidents", [])
    )
    prompt_string = to_prompt_string(assembled)
    
    try:
        # Call OpenAI without streaming
        response = await client.chat.completions.create(
            model="gpt-4o",
            stream=False,
            temperature=0,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": prompt_string}
            ]
        )
        
        # Parse response
        content = response.choices[0].message.content
        data = json.loads(content)
        
        # Validate against Pydantic model
        return IncidentAnalysis.model_validate(data)
        
    except json.JSONDecodeError:
        if retry:
            # Retry once with note about valid JSON
            retry_prompt = prompt_string + "\n\n[SYSTEM NOTE: Your previous response was not valid JSON. Please ensure your response is valid JSON only, with no markdown formatting or additional text.]"
            
            response = await client.chat.completions.create(
                model="gpt-4o",
                stream=False,
                temperature=0,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": retry_prompt}
                ]
            )
            
            content = response.choices[0].message.content
            data = json.loads(content)
            return IncidentAnalysis.model_validate(data)
        else:
            raise
